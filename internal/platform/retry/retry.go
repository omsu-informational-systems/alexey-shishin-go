package retry

import (
	"context"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
)

const (
	defaultBackoffFloor   = 200 * time.Millisecond
	defaultBackoffCeiling = 5 * time.Second
)

func Backoff(attempt int, backoffMin, backoffMax time.Duration) time.Duration {
	if backoffMin <= 0 {
		backoffMin = defaultBackoffFloor
	}

	if backoffMax <= 0 {
		backoffMax = defaultBackoffCeiling
	}

	d := backoffMin
	for i := 1; i < attempt; i++ {
		d *= 2
		if d > backoffMax {
			return backoffMax
		}
	}

	if d > backoffMax {
		return backoffMax
	}

	return d
}

func SleepOrDone(ctx context.Context, d time.Duration) error {
	return clock.Sleep(ctx, clock.System(), d)
}
