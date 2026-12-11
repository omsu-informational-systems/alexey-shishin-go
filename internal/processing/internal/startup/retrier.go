package startup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

const (
	unavailableBackoffFloor   = 500 * time.Millisecond
	unavailableBackoffCeiling = 5 * time.Second
)

type Retrier struct {
	logger *slog.Logger
	sleep  func(ctx context.Context, d time.Duration) error
}

func NewRetrier(logger *slog.Logger) *Retrier {
	return &Retrier{logger: logger, sleep: retry.SleepOrDone}
}

func (r *Retrier) Do(ctx context.Context, operation string, call func() error) error {
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil || !errors.Is(err, ledger.ErrUnavailable) {
			return err
		}

		r.logger.Warn("storage unavailable, retrying",
			"operation", operation,
			"attempt", attempt,
			"error", err.Error(),
		)

		delay := retry.Backoff(attempt, unavailableBackoffFloor, unavailableBackoffCeiling)
		if sleepErr := r.sleep(ctx, delay); sleepErr != nil {
			return fmt.Errorf("%s: retry aborted: %w", operation, err)
		}
	}
}
