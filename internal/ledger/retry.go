package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/retry"
)

const (
	retryBackoffMin = 200 * time.Millisecond
	retryBackoffMax = 5 * time.Second
)

type candleHandler interface {
	HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error
}

type RetryingHandler struct {
	Next   candleHandler
	Logger *slog.Logger

	sleep func(ctx context.Context, d time.Duration) error
}

func (h *RetryingHandler) log() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}
	return slog.Default()
}

func (h *RetryingHandler) sleepFor(ctx context.Context, d time.Duration) error {
	if h.sleep != nil {
		return h.sleep(ctx, d)
	}
	return retry.SleepOrDone(ctx, d)
}

func (h *RetryingHandler) HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	for attempt := 1; ; attempt++ {
		err := h.Next.HandleCandle(ctx, env, payload)
		if err == nil || !errors.Is(err, ErrUnavailable) {
			return err
		}

		h.log().Warn("storage unavailable, retrying candle",
			"eventId", env.EventID,
			"runId", payload.RunID,
			"ticker", payload.Instrument.Ticker,
			"sequenceNumber", payload.SequenceNumber,
			"attempt", attempt,
			"error", err.Error(),
		)

		if sleepErr := h.sleepFor(ctx, retry.Backoff(attempt, retryBackoffMin, retryBackoffMax)); sleepErr != nil {
			return fmt.Errorf("ledger: retry aborted: %w", err)
		}
	}
}
