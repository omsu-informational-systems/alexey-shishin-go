package recommendationresult

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

const (
	fetchBackoffFloor   = time.Second
	fetchBackoffCeiling = 30 * time.Second
)

type Tally struct {
	Accepted    int64
	NotAccepted int64
	Skipped     int64
}

type Consumer struct {
	Source   Source
	Identity account.Identity
	Logger   *slog.Logger
	Clock    clock.Clock

	accepted    atomic.Int64
	notAccepted atomic.Int64
	skipped     atomic.Int64
}

func (c *Consumer) log() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}

	return slog.Default()
}

func (c *Consumer) clockOrDefault() clock.Clock {
	if c.Clock != nil {
		return c.Clock
	}

	return clock.System()
}

func (c *Consumer) Tally() Tally {
	return Tally{Accepted: c.accepted.Load(), NotAccepted: c.notAccepted.Load(), Skipped: c.skipped.Load()}
}

func (c *Consumer) Run(ctx context.Context) {
	failures := 0

	for ctx.Err() == nil {
		delivery, err := c.Source.Fetch(ctx)
		if err != nil {
			failures++

			if !c.backOff(ctx, failures, err) {
				return
			}

			continue
		}

		failures = 0

		c.handle(ctx, &delivery)
	}
}

func (c *Consumer) backOff(ctx context.Context, failures int, cause error) bool {
	if ctx.Err() != nil {
		return false
	}

	c.log().Warn("recommendation result fetch failed, retrying", "error", cause.Error())

	pause := retry.Backoff(failures, fetchBackoffFloor, fetchBackoffCeiling)

	return clock.Sleep(ctx, c.clockOrDefault(), pause) == nil
}

func (c *Consumer) handle(ctx context.Context, delivery *Delivery) {
	result, ok := delivery.Result()

	switch {
	case !ok:
		c.skipped.Add(1)
	case result.IsFor(c.Identity):
		c.record(&result)
	}

	if err := delivery.Commit(context.WithoutCancel(ctx)); err != nil {
		c.log().Warn("recommendation result commit failed", "error", err.Error())
	}
}

func (c *Consumer) record(result *Result) {
	if result.Accepted() {
		c.accepted.Add(1)
	} else {
		c.notAccepted.Add(1)
	}

	tally := c.Tally()
	attributes := resultAttributes(result)
	attributes = append(attributes, "accepted", tally.Accepted, "notAccepted", tally.NotAccepted)

	c.log().Info("recommendation result received", attributes...)
}

func resultAttributes(result *Result) []any {
	attributes := []any{
		"eventId", result.EventID(),
		"causationId", result.CausationID(),
		"recommendationId", result.RecommendationID(),
		"sourceEventId", result.SourceEventID(),
		"runId", result.RunID(),
		"ticker", result.Ticker(),
		"sequenceNumber", result.SequenceNumber(),
		"recommendationStatus", string(result.Status()),
		"statusReason", result.StatusReason(),
		"accountSignal", result.AccountSignal(),
	}

	if execution, ok := result.Execution(); ok {
		attributes = append(attributes,
			"executionStatus", string(execution.Status()),
			"executionSide", execution.Side(),
			"executionQuantity", execution.Quantity(),
		)
	}

	return attributes
}
