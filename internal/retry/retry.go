package retry

import (
	"context"
	"time"
)

const (
	defaultBackoffMin = 200 * time.Millisecond
	defaultBackoffMax = 5 * time.Second
)

func Backoff(attempt int, min, max time.Duration) time.Duration {
	if min <= 0 {
		min = defaultBackoffMin
	}

	if max <= 0 {
		max = defaultBackoffMax
	}

	d := min
	for i := 1; i < attempt; i++ {
		d *= 2
		if d > max {
			return max
		}
	}

	if d > max {
		return max
	}

	return d
}

func SleepOrDone(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
