package candles

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

const (
	eventTypeCandleClosed    = "market.candle.closed"
	defaultFetchRetryBackoff = time.Second
)

type messageSource interface {
	Fetch(ctx context.Context) (broker.Message, error)
	Commit(ctx context.Context, msg broker.Message) error
}

type Handler interface {
	HandleCandle(ctx context.Context, env events.Envelope, c events.CandleClosedPayload) error
}

type Consumer struct {
	Source   messageSource
	Handlers []Handler
	Logger   *slog.Logger
}

func New(source messageSource, logger *slog.Logger, handlers ...Handler) *Consumer {
	return &Consumer{Source: source, Handlers: handlers, Logger: logger}
}

func (c *Consumer) log() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

func (c *Consumer) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		msg, err := c.Source.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log().Warn("candle fetch failed, retrying", "error", err.Error())
			select {
			case <-time.After(defaultFetchRetryBackoff):
				continue
			case <-ctx.Done():
				return
			}
		}

		if err := c.handle(ctx, msg); err != nil {
			c.log().Warn("candle handling failed, skipping", "error", err.Error())
			continue
		}
	}
}

func (c *Consumer) handle(ctx context.Context, msg broker.Message) error {
	var envelope events.Envelope
	if err := json.Unmarshal(msg.Value, &envelope); err != nil {
		return fmt.Errorf("candles: decode envelope: %w", err)
	}

	if envelope.EventType != eventTypeCandleClosed {
		c.log().Debug("candle consumer skipped unexpected event type",
			"eventId", envelope.EventID, "eventType", envelope.EventType)
		if err := c.Source.Commit(ctx, msg); err != nil {
			return fmt.Errorf("candles: commit skipped event: %w", err)
		}
		return nil
	}

	if err := validateCandleEnvelope(envelope); err != nil {
		c.log().Warn("candle message failed envelope validation, skipping", "eventId", envelope.EventID, "error", err.Error())
		if commitErr := c.Source.Commit(ctx, msg); commitErr != nil {
			return fmt.Errorf("candles: commit invalid envelope: %w", commitErr)
		}
		return nil
	}

	var payload events.CandleClosedPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		return fmt.Errorf("candles: decode payload: %w", err)
	}

	if err := validateCandlePayload(payload); err != nil {
		c.log().Warn("candle message failed payload validation, skipping", "eventId", envelope.EventID, "error", err.Error())
		if commitErr := c.Source.Commit(ctx, msg); commitErr != nil {
			return fmt.Errorf("candles: commit invalid payload: %w", commitErr)
		}
		return nil
	}

	for _, handler := range c.Handlers {
		if err := handler.HandleCandle(ctx, envelope, payload); err != nil {
			return fmt.Errorf("candles: handler: %w", err)
		}
	}

	if err := c.Source.Commit(ctx, msg); err != nil {
		return fmt.Errorf("candles: commit: %w", err)
	}
	return nil
}
