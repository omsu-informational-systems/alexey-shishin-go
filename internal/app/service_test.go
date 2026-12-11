package app_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/app"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
)

type fakeRegistrar struct {
	result identity.RegistrationResult
	err    error
}

func (r fakeRegistrar) Run(context.Context) (identity.RegistrationResult, error) {
	return r.result, r.err
}

type fakeRunner struct {
	calls   atomic.Int32
	started chan struct{}
}

func newFakeRunner() *fakeRunner { return &fakeRunner{started: make(chan struct{}, 1)} }

func (r *fakeRunner) Run(ctx context.Context) {
	r.calls.Add(1)

	r.started <- struct{}{}

	<-ctx.Done()
}

func runAsync(ctx context.Context, s *app.Service) <-chan struct{} {
	done := make(chan struct{})

	go func() {
		s.Run(ctx)
		close(done)
	}()

	return done
}

func awaitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("Run did not return")
	}
}

func TestRunStartsNoRunnerWhenRegistrationRejected(t *testing.T) {
	t.Parallel()

	r := newFakeRunner()
	s := &app.Service{
		Registrar:    fakeRegistrar{result: identity.RegistrationResult{Status: identity.StatusRejected, Reason: "bad"}},
		OnRegistered: []app.Runner{r},
	}

	awaitDone(t, runAsync(context.Background(), s))

	if got := r.calls.Load(); got != 0 {
		t.Fatalf("expected no runner call on REJECTED, got %d", got)
	}
}

func TestRunStartsEveryRunnerWhenRegistered(t *testing.T) {
	t.Parallel()

	first, second := newFakeRunner(), newFakeRunner()
	s := &app.Service{
		Registrar:    fakeRegistrar{result: identity.RegistrationResult{Status: identity.StatusRegistered}},
		OnRegistered: []app.Runner{first, second},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, s)

	for _, r := range []*fakeRunner{first, second} {
		select {
		case <-r.started:
		case <-time.After(5 * time.Second):
			t.Fatalf("runner was not started")
		}
	}

	cancel()
	awaitDone(t, done)

	if first.calls.Load() != 1 || second.calls.Load() != 1 {
		t.Fatalf("expected each runner called once, got %d and %d", first.calls.Load(), second.calls.Load())
	}
}

func TestRunStartsNoRunnerWhenRegistrarFails(t *testing.T) {
	t.Parallel()

	r := newFakeRunner()
	s := &app.Service{
		Registrar:    fakeRegistrar{err: errors.New("boom")},
		OnRegistered: []app.Runner{r},
	}

	awaitDone(t, runAsync(context.Background(), s))

	if got := r.calls.Load(); got != 0 {
		t.Fatalf("expected no runner call on registrar error, got %d", got)
	}
}

func TestRunReturnsWhenContextCancelledDuringRegistration(t *testing.T) {
	t.Parallel()

	r := newFakeRunner()
	blocking := app.RegistrarFunc(func(ctx context.Context) (identity.RegistrationResult, error) {
		<-ctx.Done()

		return identity.RegistrationResult{}, ctx.Err()
	})
	s := &app.Service{Registrar: blocking, OnRegistered: []app.Runner{r}}

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, s)

	cancel()
	awaitDone(t, done)

	if got := r.calls.Load(); got != 0 {
		t.Fatalf("expected no runner call after cancel, got %d", got)
	}
}

func TestRunWaitsForRunnersAndReturnsOnContextCancel(t *testing.T) {
	t.Parallel()

	r := newFakeRunner()
	s := &app.Service{
		Registrar:    fakeRegistrar{result: identity.RegistrationResult{Status: identity.StatusRegistered}},
		OnRegistered: []app.Runner{r},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, s)

	<-r.started

	select {
	case <-done:
		t.Fatalf("Run returned while a runner was still running")
	case <-time.After(20 * time.Millisecond):
	}

	cancel()
	awaitDone(t, done)
}
