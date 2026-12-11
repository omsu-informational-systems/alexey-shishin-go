package candles

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

const defaultFetchRetryBackoff = time.Second

type Handler interface {
	HandleCandle(ctx context.Context, cc market.CandleClosed) error
}

type Consumer struct {
	Source   Source
	Handlers []Handler
	Logger   *slog.Logger
}

func New(source Source, logger *slog.Logger, handlers ...Handler) *Consumer {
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

		delivery, err := c.Source.Fetch(ctx)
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

		if err := c.handle(ctx, &delivery); err != nil {
			c.log().Warn("candle handling failed, skipping", "error", err.Error())

			continue
		}
	}
}

func (c *Consumer) handle(ctx context.Context, delivery *Delivery) error {
	switch delivery.outcome {
	case deliveryFailed:
		return fmt.Errorf("candles: decode: %w", delivery.err)
	case deliverySkipped:
		if err := delivery.Commit(ctx); err != nil {
			return fmt.Errorf("candles: commit skipped event: %w", err)
		}

		return nil
	case deliveryDecoded:
	}

	for _, handler := range c.Handlers {
		if err := handler.HandleCandle(ctx, delivery.candle); err != nil {
			return fmt.Errorf("candles: handler: %w", err)
		}
	}

	if err := delivery.Commit(ctx); err != nil {
		return fmt.Errorf("candles: commit: %w", err)
	}

	return nil
}
