package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events/candleevents"
)

type rawCandleReader interface {
	Fetch(ctx context.Context) (broker.Message, error)
	Commit(ctx context.Context, msg broker.Message) error
}

type CandleSource struct {
	Consumer rawCandleReader
	Logger   *slog.Logger
}

func NewCandleSource(consumer rawCandleReader, logger *slog.Logger) (*CandleSource, error) {
	if consumer == nil {
		return nil, errors.New("messaging: candle source requires a consumer")
	}

	return &CandleSource{Consumer: consumer, Logger: logger}, nil
}

func (s *CandleSource) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}

	return slog.Default()
}

func (s *CandleSource) Fetch(ctx context.Context) (candles.Delivery, error) {
	msg, err := s.Consumer.Fetch(ctx)
	if err != nil {
		return candles.Delivery{}, err
	}

	return s.decode(&msg), nil
}

func (s *CandleSource) decode(msg *broker.Message) candles.Delivery {
	commit := func(ctx context.Context) error { return s.Consumer.Commit(ctx, *msg) }

	var envelope events.Envelope
	if err := json.Unmarshal(msg.Value, &envelope); err != nil {
		return candles.NewFailedDelivery(fmt.Errorf("candles: decode envelope: %w", err))
	}

	if envelope.EventType != eventTypeCandleClosed {
		s.log().Debug("candle consumer skipped unexpected event type",
			"eventId", envelope.EventID, "eventType", envelope.EventType)

		return candles.NewSkippedDelivery(commit)
	}

	if err := validateCandleEnvelope(&envelope); err != nil {
		s.log().Warn("candle message failed envelope validation, skipping", "eventId", envelope.EventID, "error", err.Error())

		return candles.NewSkippedDelivery(commit)
	}

	var payload candleevents.CandleClosedPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		return candles.NewFailedDelivery(fmt.Errorf("candles: decode payload: %w", err))
	}

	candle, err := market.NewCandle(candleParamsOf(&payload))
	if err != nil {
		s.log().Warn("candle message failed payload validation, skipping", "eventId", envelope.EventID, "error", err.Error())

		return candles.NewSkippedDelivery(commit)
	}

	cc := market.NewCandleClosed(envelope.EventID, envelope.CorrelationID, envelope.OccurredAt, candle)

	return candles.NewDecodedDelivery(cc, commit)
}
