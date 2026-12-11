package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

const (
	retryBackoffFloor   = 200 * time.Millisecond
	retryBackoffCeiling = 5 * time.Second
)

type candleHandler interface {
	HandleCandle(ctx context.Context, cc market.CandleClosed) error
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

func (h *RetryingHandler) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	for attempt := 1; ; attempt++ {
		err := h.Next.HandleCandle(ctx, cc)
		if err == nil || !errors.Is(err, ErrUnavailable) {
			return err
		}

		candle := cc.Candle()
		h.log().Warn("storage unavailable, retrying candle",
			"eventId", cc.EventID(),
			"runId", candle.RunID(),
			"ticker", candle.Instrument().Ticker,
			"sequenceNumber", candle.SequenceNumber(),
			"attempt", attempt,
			"error", err.Error(),
		)

		if sleepErr := h.sleepFor(ctx, retry.Backoff(attempt, retryBackoffFloor, retryBackoffCeiling)); sleepErr != nil {
			return fmt.Errorf("ledger: retry aborted: %w", err)
		}
	}
}
