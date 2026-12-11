package messaging_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candleevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker/brokertest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
)

func validCandlePayload() candleevents.CandleClosedPayload {
	return candleevents.CandleClosedPayload{
		RunID:          "run-1",
		Instrument:     candleevents.Instrument{Ticker: "SBER"},
		SequenceNumber: 1,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}
}

func TestNewCandleSourceRejectsNilConsumer(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewCandleSource(nil, nil); err == nil {
		t.Fatal("expected an error for a nil consumer")
	}
}

func TestCandleSourceFetchDecodesValidCandle(t *testing.T) {
	t.Parallel()

	env := eventstest.NewEnvelope(messaging.EventTypeCandleClosed, "corr-1", "platform", nil, validCandlePayload())
	reader := &brokertest.Consumer{Queue: []broker.Message{brokertest.EnvelopeMessage(t, "market.candle.closed", &env)}}
	source := &messaging.CandleSource{Consumer: reader}

	delivery, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	cc := delivery.Candle()
	if cc.Candle().RunID() != "run-1" || cc.Candle().Instrument().Ticker != "SBER" {
		t.Fatalf("unexpected candle: %+v", cc.Candle())
	}

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.Commits()) != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", len(reader.Commits()))
	}
}

func TestCandleSourceFetchFailsWithoutCommittingOnBrokenEnvelopeJSON(t *testing.T) {
	t.Parallel()

	reader := &brokertest.Consumer{Queue: []broker.Message{{Value: []byte("not-json")}}}
	source := &messaging.CandleSource{Consumer: reader}

	delivery, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected fetch error: %v", err)
	}

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("commit on a failed delivery must be a no-op: %v", err)
	}

	if len(reader.Commits()) != 0 {
		t.Fatalf("expected no commit for broken envelope JSON, got %d", len(reader.Commits()))
	}
}

func TestCandleSourceDecodeBrokenPayloadJSONFailsWithoutCommit(t *testing.T) {
	t.Parallel()

	env := eventstest.NewEnvelope(messaging.EventTypeCandleClosed, "corr-1", "platform", nil, "not-an-object")
	reader := &brokertest.Consumer{}
	source := &messaging.CandleSource{Consumer: reader}

	msg := brokertest.EnvelopeMessage(t, "market.candle.closed", &env)
	delivery := source.DecodeMessage(&msg)

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("commit on a failed delivery must be a no-op: %v", err)
	}

	if len(reader.Commits()) != 0 {
		t.Fatalf("expected no commit for broken payload JSON, got %d", len(reader.Commits()))
	}
}

func TestCandleSourceDecodeSkipsAndCommitsForForeignEventType(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	reader := &brokertest.Consumer{}
	source := &messaging.CandleSource{Consumer: reader, Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}

	env := eventstest.NewEnvelope("market.candle.opened", "corr-1", "platform", nil, candleevents.CandleClosedPayload{RunID: "run-1"})
	msg := brokertest.EnvelopeMessage(t, "market.candle.closed", &env)
	delivery := source.DecodeMessage(&msg)

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.Commits()) != 1 {
		t.Fatalf("expected exactly 1 commit for a foreign event type, got %d", len(reader.Commits()))
	}

	if !strings.Contains(logs.String(), "skipped unexpected event type") {
		t.Fatalf("expected a debug log about the skipped event type, got: %s", logs.String())
	}
}

func TestCandleSourceDecodeSkipsAndCommitsForEachInvalidEnvelopeField(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"missing correlationId": `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","producer":"platform","payload":{"runId":"run-1"}}`,
		"missing producer":      `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","payload":{"runId":"run-1"}}`,
		"missing schemaVersion": `{"eventId":"e1","eventType":"market.candle.closed","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":{"runId":"run-1"}}`,
		"missing eventId":       `{"eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":{"runId":"run-1"}}`,
		"null payload":          `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":null}`,
	}

	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			reader := &brokertest.Consumer{}
			source := &messaging.CandleSource{Consumer: reader, Logger: slog.New(slog.NewTextHandler(&logs, nil))}

			msg := broker.Message{Value: []byte(raw)}
			delivery := source.DecodeMessage(&msg)

			if err := delivery.Commit(context.Background()); err != nil {
				t.Fatalf("unexpected commit error for %s: %v", name, err)
			}

			if len(reader.Commits()) != 1 {
				t.Fatalf("expected exactly 1 commit for %s, got %d", name, len(reader.Commits()))
			}

			if !strings.Contains(logs.String(), "envelope validation") {
				t.Fatalf("expected a warn log about envelope validation for %s, got: %s", name, logs.String())
			}
		})
	}
}

func TestCandleSourceDecodeSkipsAndCommitsForInvalidPayload(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	reader := &brokertest.Consumer{}
	source := &messaging.CandleSource{Consumer: reader, Logger: slog.New(slog.NewTextHandler(&logs, nil))}

	payload := candleevents.CandleClosedPayload{
		RunID:      "",
		Instrument: candleevents.Instrument{Ticker: "SBER"},
		Open:       "100.50",
		High:       "101.00",
		Low:        "99.90",
		Close:      "100.80",
	}
	env := eventstest.NewEnvelope(messaging.EventTypeCandleClosed, "corr-1", "platform", nil, payload)

	msg := brokertest.EnvelopeMessage(t, "market.candle.closed", &env)
	delivery := source.DecodeMessage(&msg)

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.Commits()) != 1 {
		t.Fatalf("expected exactly 1 commit for invalid payload, got %d", len(reader.Commits()))
	}

	if !strings.Contains(logs.String(), "payload validation") {
		t.Fatalf("expected a warn log about payload validation, got: %s", logs.String())
	}
}

func TestCandleSourceFetchPropagatesUnderlyingFetchError(t *testing.T) {
	t.Parallel()

	reader := &brokertest.Consumer{FetchErr: context.DeadlineExceeded}
	source := &messaging.CandleSource{Consumer: reader}

	if _, err := source.Fetch(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the underlying fetch error to propagate, got %v", err)
	}
}
