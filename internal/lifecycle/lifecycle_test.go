package lifecycle_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/lifecycle"
)

type fakeOrderRecorder struct {
	mu    sync.Mutex
	order []string
}

func (r *fakeOrderRecorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.order = append(r.order, name)
}

func (r *fakeOrderRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]string, len(r.order))
	copy(out, r.order)

	return out
}

type fakeServer struct {
	recorder *fakeOrderRecorder
}

func (s *fakeServer) Shutdown(_ context.Context) error {
	s.recorder.record("server.Shutdown")

	return nil
}

type fakeReaders struct {
	recorder *fakeOrderRecorder
}

func (r *fakeReaders) CloseConsumers() {
	r.recorder.record("readers.CloseConsumers")
}

type fakeProducer struct {
	recorder *fakeOrderRecorder
	err      error
}

func (p *fakeProducer) Close() error {
	p.recorder.record("producer.Close")

	return p.err
}

type fakePersistence struct {
	recorder *fakeOrderRecorder
}

func (p *fakePersistence) Close() {
	p.recorder.record("persistence.Close")
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(discardWriter{}, nil))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestServeShutdownOrderOnSignal(t *testing.T) {
	t.Parallel()

	recorder := &fakeOrderRecorder{}
	ctx, cancel := context.WithCancel(context.Background())
	serviceDone := make(chan struct{})
	close(serviceDone)

	var fatalCalled bool

	cancel()

	lifecycle.Serve(&lifecycle.Options{
		Server:          &fakeServer{recorder: recorder},
		ServeErr:        make(chan error),
		Ctx:             ctx,
		Stop:            func() { recorder.record("stop") },
		ServiceDone:     serviceDone,
		ShutdownTimeout: time.Second,
		Readers:         &fakeReaders{recorder: recorder},
		Producer:        &fakeProducer{recorder: recorder},
		Persistence:     &fakePersistence{recorder: recorder},
		Logger:          discardLogger(),
		Fatal:           func(_ string, _ error) { fatalCalled = true },
	})

	if fatalCalled {
		t.Fatalf("fatal must not be called on clean shutdown")
	}

	want := []string{"server.Shutdown", "stop", "readers.CloseConsumers", "producer.Close", "persistence.Close"}

	got := recorder.snapshot()
	if len(got) != len(want) {
		t.Fatalf("order = %v, want %v", got, want)
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

func TestServeWaitsForServiceDoneTimeout(t *testing.T) {
	t.Parallel()

	recorder := &fakeOrderRecorder{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	serviceDone := make(chan struct{})

	lifecycle.Serve(&lifecycle.Options{
		Server:          &fakeServer{recorder: recorder},
		ServeErr:        make(chan error),
		Ctx:             ctx,
		Stop:            func() {},
		ServiceDone:     serviceDone,
		ShutdownTimeout: 10 * time.Millisecond,
		Readers:         &fakeReaders{recorder: recorder},
		Producer:        &fakeProducer{recorder: recorder},
		Persistence:     &fakePersistence{recorder: recorder},
		Logger:          discardLogger(),
		Fatal:           func(_ string, _ error) {},
	})

	got := recorder.snapshot()
	if len(got) == 0 || got[len(got)-1] != "persistence.Close" {
		t.Fatalf("expected shutdown sequence to complete after timeout, got %v", got)
	}
}

func TestServeServerFailureCallsFatal(t *testing.T) {
	t.Parallel()

	recorder := &fakeOrderRecorder{}
	ctx := context.Background()

	serveErr := make(chan error, 1)
	serveErr <- errors.New("boom")

	serviceDone := make(chan struct{})
	close(serviceDone)

	var (
		fatalMessage string
		fatalErr     error
	)

	lifecycle.Serve(&lifecycle.Options{
		Server:          &fakeServer{recorder: recorder},
		ServeErr:        serveErr,
		Ctx:             ctx,
		Stop:            func() {},
		ServiceDone:     serviceDone,
		ShutdownTimeout: time.Second,
		Readers:         &fakeReaders{recorder: recorder},
		Producer:        &fakeProducer{recorder: recorder},
		Persistence:     &fakePersistence{recorder: recorder},
		Logger:          discardLogger(),
		Fatal: func(message string, err error) {
			fatalMessage = message
			fatalErr = err
		},
	})

	if fatalMessage != "server failed" || fatalErr == nil {
		t.Fatalf("expected fatal(\"server failed\", err), got message=%q err=%v", fatalMessage, fatalErr)
	}
}

func TestServeIgnoresServerClosedError(t *testing.T) {
	t.Parallel()

	recorder := &fakeOrderRecorder{}
	ctx := context.Background()

	serveErr := make(chan error, 1)
	serveErr <- http.ErrServerClosed

	serviceDone := make(chan struct{})
	close(serviceDone)

	var fatalCalled bool

	lifecycle.Serve(&lifecycle.Options{
		Server:          &fakeServer{recorder: recorder},
		ServeErr:        serveErr,
		Ctx:             ctx,
		Stop:            func() { recorder.record("stop") },
		ServiceDone:     serviceDone,
		ShutdownTimeout: time.Second,
		Readers:         &fakeReaders{recorder: recorder},
		Producer:        &fakeProducer{recorder: recorder},
		Persistence:     &fakePersistence{recorder: recorder},
		Logger:          discardLogger(),
		Fatal:           func(_ string, _ error) { fatalCalled = true },
	})

	if fatalCalled {
		t.Fatalf("fatal must not be called for http.ErrServerClosed")
	}
}
