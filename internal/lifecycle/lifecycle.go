package lifecycle

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"
)

type Shutdowner interface {
	Shutdown(ctx context.Context) error
}

type ConsumerCloser interface {
	CloseConsumers()
}

type VoidCloser interface {
	Close()
}

type Options struct {
	Server          Shutdowner
	ServeErr        <-chan error
	Ctx             context.Context
	Stop            context.CancelFunc
	ServiceDone     <-chan struct{}
	ShutdownTimeout time.Duration
	Readers         ConsumerCloser
	Producer        io.Closer
	Persistence     VoidCloser
	Logger          *slog.Logger
	Fatal           func(message string, err error)
}

func Serve(opts *Options) {
	select {
	case err := <-opts.ServeErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			opts.Fatal("server failed", err)
		}
	case <-opts.Ctx.Done():
		opts.Logger.Info("shutdown signal received, draining connections")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
		defer cancel()

		if err := opts.Server.Shutdown(shutdownCtx); err != nil {
			opts.Fatal("graceful shutdown failed", err)
		}

		opts.Logger.Info("shutdown complete")
	}

	opts.Stop()

	select {
	case <-opts.ServiceDone:
	case <-time.After(opts.ShutdownTimeout):
		opts.Logger.Warn("background tasks did not stop in time", "timeout", opts.ShutdownTimeout.String())
	}

	opts.Readers.CloseConsumers()

	if err := opts.Producer.Close(); err != nil {
		opts.Logger.Error("producer close failed", "error", err.Error())
	}

	opts.Persistence.Close()
}
