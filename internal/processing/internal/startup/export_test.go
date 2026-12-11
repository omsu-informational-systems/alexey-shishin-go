package startup

import (
	"context"
	"log/slog"
	"time"
)

func NewTestRetrier(logger *slog.Logger, sleep func(ctx context.Context, d time.Duration) error) *Retrier {
	return &Retrier{logger: logger, sleep: sleep}
}
