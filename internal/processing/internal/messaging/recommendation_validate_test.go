package messaging_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
)

type wireSample struct {
	env      events.Envelope
	payload  recommendationevents.RecommendationCreatedPayload
	identity identity.Identity
}

func identityOfWire(t *testing.T, env *events.Envelope, payload *recommendationevents.RecommendationCreatedPayload) identity.Identity {
	t.Helper()

	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    "identity-secret",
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

	return registered
}

func loadWireSample(t *testing.T) wireSample {
	t.Helper()

	env := readGoldenEnvelope(t, "envelope-wire-sample.json").Env

	var payload recommendationevents.RecommendationCreatedPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	return wireSample{env: env, payload: payload, identity: identityOfWire(t, &env, &payload)}
}

func (s *wireSample) validate() error {
	return messaging.CheckRecommendationEnvelope(&s.env, &s.payload, &s.identity)
}

func problemsOf(t *testing.T, err error) []string {
	t.Helper()

	var invalid *messaging.InvalidRecommendationError
	if !errors.As(err, &invalid) {
		t.Fatalf("expected *InvalidRecommendationError, got %T: %v", err, err)
	}

	return invalid.Problems
}

func hasProblemAbout(problems []string, field string) bool {
	for _, problem := range problems {
		if strings.HasPrefix(problem, field+":") {
			return true
		}
	}

	return false
}

func TestValidateRecommendationEnvelopeAcceptsWireSample(t *testing.T) {
	t.Parallel()

	sample := loadWireSample(t)

	if err := sample.validate(); err != nil {
		t.Fatalf("expected the wire sample to be valid, got %v", err)
	}
}

func TestValidateRecommendationEnvelopeRejectsEachBrokenRule(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		field  string
		mutate func(*wireSample)
	}{
		{"eventId missing", "eventId", func(s *wireSample) { s.env.EventID = "" }},
		{"eventType foreign", "eventType", func(s *wireSample) { s.env.EventType = "strategy.recommendation.result" }},
		{"schemaVersion foreign", "schemaVersion", func(s *wireSample) { s.env.SchemaVersion = "2.0" }},
		{"occurredAt zero", "occurredAt", func(s *wireSample) { s.env.OccurredAt = time.Time{} }},
		{"correlationId missing", "correlationId", func(s *wireSample) { s.env.CorrelationID = "" }},
		{"causationId nil", "causationId", func(s *wireSample) { s.env.CausationID = nil }},
		{"causationId differs from sourceEventId", "causationId", func(s *wireSample) {
			other := "another-candle"
			s.env.CausationID = &other
		}},
		{"producer differs from serviceName", "producer", func(s *wireSample) { s.env.Producer = "intruder-service" }},
		{"accountId differs", "payload.accountId", func(s *wireSample) { s.payload.AccountID = "intruder-account" }},
		{"strategyId differs", "payload.strategyId", func(s *wireSample) { s.payload.StrategyID = "intruder-strategy" }},
		{"groupId differs", "payload.groupId", func(s *wireSample) { s.payload.GroupID = "intruder-group" }},
		{"secretKey missing", "payload.secretKey", func(s *wireSample) { s.payload.SecretKey = "" }},
		{"recommendationId missing", "payload.recommendationId", func(s *wireSample) { s.payload.RecommendationID = "" }},
		{"sourceEventId missing", "payload.sourceEventId", func(s *wireSample) { s.payload.SourceEventID = "" }},
		{"runId missing", "payload.runId", func(s *wireSample) { s.payload.RunID = "" }},
		{"instrument missing", "payload.instrument", func(s *wireSample) { s.payload.Instrument = "" }},
		{"reason missing", "payload.reason", func(s *wireSample) { s.payload.Reason = "" }},
		{"processingTimeMs negative", "payload.processingTimeMs", func(s *wireSample) { s.payload.ProcessingTimeMs = -1 }},
		{"signal unknown", "payload.signal", func(s *wireSample) { s.payload.Signal = "WAIT" }},
		{"signal empty", "payload.signal", func(s *wireSample) { s.payload.Signal = "" }},
		{"signal lowercase", "payload.signal", func(s *wireSample) { s.payload.Signal = "buy" }},
		{"confidence negative", "payload.confidence", func(s *wireSample) { s.payload.Confidence = -0.1 }},
		{"confidence above one", "payload.confidence", func(s *wireSample) { s.payload.Confidence = 1.1 }},
		{"confidence NaN", "payload.confidence", func(s *wireSample) { s.payload.Confidence = math.NaN() }},
		{"confidence infinite", "payload.confidence", func(s *wireSample) { s.payload.Confidence = math.Inf(1) }},
		{"quantity negative", "payload.suggestedQuantity", func(s *wireSample) { s.payload.SuggestedQuantity = -1 }},
		{"BUY with zero quantity", "payload.suggestedQuantity", func(s *wireSample) {
			s.payload.Signal = "BUY"
			s.payload.SuggestedQuantity = 0
		}},
		{"SELL with zero quantity", "payload.suggestedQuantity", func(s *wireSample) {
			s.payload.Signal = "SELL"
			s.payload.SuggestedQuantity = 0
		}},
		{"HOLD with quantity", "payload.suggestedQuantity", func(s *wireSample) {
			s.payload.Signal = "HOLD"
			s.payload.SuggestedQuantity = 1
		}},
		{"dataQuality unknown", "payload.dataQuality", func(s *wireSample) { s.payload.DataQuality = "BAD" }},
		{"dataQuality empty", "payload.dataQuality", func(s *wireSample) { s.payload.DataQuality = "" }},
		{"metadata nil", "payload.metadata", func(s *wireSample) { s.payload.Metadata = nil }},
		{"metadata NaN", "payload.metadata", func(s *wireSample) { s.payload.Metadata = map[string]any{"deviation": math.NaN()} }},
		{"metadata infinite", "payload.metadata", func(s *wireSample) { s.payload.Metadata = map[string]any{"deviation": math.Inf(-1)} }},
		{"metadata unsupported", "payload.metadata", func(s *wireSample) { s.payload.Metadata = map[string]any{"channel": make(chan int)} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sample := loadWireSample(t)
			tc.mutate(&sample)

			problems := problemsOf(t, sample.validate())
			if !hasProblemAbout(problems, tc.field) {
				t.Fatalf("expected a problem about %s, got %v", tc.field, problems)
			}
		})
	}
}

func TestValidateRecommendationEnvelopeAcceptsBoundaryValues(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*wireSample)
	}{
		{"confidence zero", func(s *wireSample) { s.payload.Confidence = 0 }},
		{"confidence one", func(s *wireSample) { s.payload.Confidence = 1 }},
		{"degraded quality", func(s *wireSample) { s.payload.DataQuality = "DEGRADED" }},
		{"HOLD with zero quantity", func(s *wireSample) {
			s.payload.Signal = "HOLD"
			s.payload.SuggestedQuantity = 0
		}},
		{"SELL with positive quantity", func(s *wireSample) {
			s.payload.Signal = "SELL"
			s.payload.SuggestedQuantity = 7
		}},
		{"zero processing time", func(s *wireSample) { s.payload.ProcessingTimeMs = 0 }},
		{"empty metadata object", func(s *wireSample) { s.payload.Metadata = map[string]any{} }},
		{"metadata of any value type", func(s *wireSample) {
			s.payload.Metadata = map[string]any{
				"text": "value", "number": 1.5, "flag": true, "nothing": nil,
				"list": []any{1, "two"}, "nested": map[string]any{"deep": 1},
			}
		}},
		{"occurredAt long ago", func(s *wireSample) { s.env.OccurredAt = time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC) }},
		{"occurredAt in the future", func(s *wireSample) { s.env.OccurredAt = time.Now().Add(48 * time.Hour) }},
		{"ids of any format", func(s *wireSample) {
			s.payload.RecommendationID = "x"
			s.payload.RunID = "run"
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sample := loadWireSample(t)
			tc.mutate(&sample)

			if err := sample.validate(); err != nil {
				t.Fatalf("expected the message to be valid, got %v", err)
			}
		})
	}
}

func TestValidateRecommendationEnvelopeReportsEveryViolation(t *testing.T) {
	t.Parallel()

	sample := loadWireSample(t)
	sample.env.EventType = "other"
	sample.payload.Signal = "WAIT"
	sample.payload.DataQuality = "BAD"
	sample.payload.Metadata = nil

	problems := problemsOf(t, sample.validate())

	for _, field := range []string{"eventType", "payload.signal", "payload.dataQuality", "payload.metadata"} {
		if !hasProblemAbout(problems, field) {
			t.Fatalf("expected a problem about %s, got %v", field, problems)
		}
	}
}

func TestValidateRecommendationEnvelopeErrorCarriesNoValues(t *testing.T) {
	t.Parallel()

	const (
		secret       = "SUPER-SECRET-KEY-VALUE"
		reasonText   = "private reasoning text"
		intruderText = "intruder-value"
	)

	sample := loadWireSample(t)
	sample.payload.SecretKey = secret
	sample.payload.Reason = reasonText
	sample.payload.AccountID = intruderText
	sample.payload.StrategyID = intruderText
	sample.payload.GroupID = intruderText
	sample.payload.Signal = intruderText
	sample.payload.DataQuality = intruderText
	sample.payload.Confidence = 42.4242
	sample.payload.SuggestedQuantity = -7777
	sample.payload.Metadata = map[string]any{"deviation": math.NaN(), "leak": secret}
	sample.env.Producer = intruderText
	sample.env.EventType = intruderText
	sample.env.SchemaVersion = intruderText

	err := sample.validate()
	if err == nil {
		t.Fatal("expected violations")
	}

	for _, forbidden := range []string{secret, reasonText, intruderText, "42.4242", "7777", "identity-secret"} {
		if strings.Contains(err.Error(), forbidden) {
			t.Fatalf("error text leaked %q: %s", forbidden, err.Error())
		}
	}
}

func TestRecommendationValidatorAcceptsEveryRecommendationGolden(t *testing.T) {
	t.Parallel()

	paths, err := filepath.Glob(goldenRecommendationPath(t, "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("list golden files: %v (found %d)", err, len(paths))
	}

	for _, path := range paths {
		name := filepath.Base(path)

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			sample := sampleForGolden(t, name)
			rec := recommendationFromEnvelope(t, &sample.env, sample.payload)
			producer := &eventstest.Producer{}
			publisher := &messaging.RecommendationPublisher{Producer: producer, Identity: sample.identity}

			if err := publisher.Publish(context.Background(), "topic", "key", rec); err != nil {
				t.Fatalf("expected %s to pass the validator, got %v", name, err)
			}

			if len(producer.Produced()) != 1 {
				t.Fatalf("expected one produced envelope, got %d", len(producer.Produced()))
			}
		})
	}
}

type decisionDump struct {
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	Metadata          map[string]any
}

func sampleForGolden(t *testing.T, name string) wireSample {
	t.Helper()

	raw, err := os.ReadFile(goldenRecommendationPath(t, name))
	if err != nil {
		t.Fatalf("read golden %s: %v", name, err)
	}

	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatalf("unmarshal golden %s: %v", name, err)
	}

	if _, isEnvelope := probe["eventType"]; isEnvelope {
		env := readGoldenEnvelope(t, name).Env

		var payload recommendationevents.RecommendationCreatedPayload
		if err := env.DecodePayload(&payload); err != nil {
			t.Fatalf("decode payload of %s: %v", name, err)
		}

		return wireSample{env: env, payload: payload, identity: identityOfWire(t, &env, &payload)}
	}

	var dump decisionDump
	if err := json.Unmarshal(raw, &dump); err != nil {
		t.Fatalf("unmarshal decision dump %s: %v", name, err)
	}

	sample := loadWireSample(t)
	sample.payload.Signal = dump.Signal
	sample.payload.Confidence = dump.Confidence
	sample.payload.SuggestedQuantity = dump.SuggestedQuantity
	sample.payload.DataQuality = dump.DataQuality
	sample.payload.Reason = dump.Reason
	sample.payload.Metadata = dump.Metadata

	return sample
}
