package clock_test

import (
	"context"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
)

func TestSystemNowAdvancesWithRealTime(t *testing.T) {
	t.Parallel()

	before := clock.System().Now()

	time.Sleep(time.Millisecond)

	after := clock.System().Now()
	if !after.After(before) {
		t.Fatalf("expected System.Now() to advance, before=%v after=%v", before, after)
	}
}

func TestSystemAfterFires(t *testing.T) {
	t.Parallel()

	select {
	case <-clock.System().After(time.Millisecond):
	case <-time.After(time.Second):
		t.Fatalf("System.After did not fire in time")
	}
}

func TestSystemWithTimeoutExpires(t *testing.T) {
	t.Parallel()

	ctx, cancel := clock.System().WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	<-ctx.Done()

	if ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", ctx.Err())
	}
}

func TestFakeNowDoesNotAdvanceOnItsOwn(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	f := clock.NewFake(start)
	if !f.Now().Equal(start) {
		t.Fatalf("expected Now() to equal start, got %v", f.Now())
	}

	time.Sleep(5 * time.Millisecond)

	if !f.Now().Equal(start) {
		t.Fatalf("expected fake clock to not advance with wall time, got %v", f.Now())
	}
}

func TestFakeAfterFiresInOrderWhenAdvanced(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	first := f.After(2 * time.Second)
	second := f.After(1 * time.Second)

	f.BlockUntil(2)

	select {
	case <-first:
		t.Fatalf("first timer fired before its deadline")
	case <-second:
		t.Fatalf("second timer fired before its deadline")
	default:
	}

	f.Advance(1 * time.Second)

	select {
	case <-second:
	case <-time.After(time.Second):
		t.Fatalf("second timer did not fire after advancing to its deadline")
	}

	select {
	case <-first:
		t.Fatalf("first timer fired too early")
	default:
	}

	f.Advance(1 * time.Second)

	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatalf("first timer did not fire after advancing to its deadline")
	}
}

func TestFakeWithTimeoutExpiresOnAdvance(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	ctx, cancel := f.WithTimeout(context.Background(), time.Second)
	defer cancel()

	f.BlockUntil(1)

	select {
	case <-ctx.Done():
		t.Fatalf("context expired before the fake clock advanced")
	default:
	}

	f.Advance(time.Second)

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatalf("context did not expire after advancing the fake clock")
	}

	if ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", ctx.Err())
	}
}

func TestFakeWithTimeoutCancelBeforeExpiryReleasesTimer(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	ctx, cancel := f.WithTimeout(context.Background(), time.Second)
	f.BlockUntil(1)
	cancel()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatalf("context should be done immediately after cancel")
	}

	if ctx.Err() != context.Canceled {
		t.Fatalf("expected Canceled, got %v", ctx.Err())
	}

	if waiters := f.Waiters(); waiters != 0 {
		t.Fatalf("expected cancel to release the timer, got %d waiters", waiters)
	}

	f.Advance(10 * time.Second)
}

func TestFakeWithTimeoutHonorsParentCancellation(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	parent, parentCancel := context.WithCancel(context.Background())

	ctx, cancel := f.WithTimeout(parent, time.Minute)
	defer cancel()

	parentCancel()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatalf("expected child context to finish when parent is cancelled")
	}

	if ctx.Err() != context.Canceled {
		t.Fatalf("expected Canceled, got %v", ctx.Err())
	}
}

func TestSleepReturnsNilAfterDelayOnSystemClock(t *testing.T) {
	t.Parallel()

	if err := clock.Sleep(context.Background(), clock.System(), time.Millisecond); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestSleepReturnsContextErrorWhenCancelledOnSystemClock(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := clock.Sleep(ctx, clock.System(), time.Second); err == nil {
		t.Fatalf("expected context error, got nil")
	}
}

func TestSleepWaitsForFakeClockToAdvance(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	done := make(chan error, 1)
	go func() {
		done <- clock.Sleep(context.Background(), f, time.Second)
	}()

	f.BlockUntil(1)

	select {
	case err := <-done:
		t.Fatalf("Sleep returned before the fake clock advanced, err=%v", err)
	default:
	}

	f.Advance(time.Second)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("Sleep did not return after advancing the fake clock")
	}
}

func TestSleepReturnsContextErrorWhenCancelledOnFakeClock(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- clock.Sleep(ctx, f, time.Second)
	}()

	f.BlockUntil(1)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("expected context error, got nil")
		}
	case <-time.After(time.Second):
		t.Fatalf("Sleep did not return after context cancellation")
	}
}

func TestFakeAdvanceConcurrentRaceClean(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(start)

	done := make(chan struct{})

	for range 20 {
		go func() {
			ch := f.After(time.Millisecond)
			<-ch

			done <- struct{}{}
		}()
	}

	go func() {
		for range 20 {
			f.BlockUntil(1)
			f.Advance(time.Millisecond)
		}
	}()

	for range 20 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timers did not all fire")
		}
	}
}
