package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/app"
	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/httpserver"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing"
)

type httpHandle struct {
	server   *http.Server
	serveErr chan error
}

type wiredService struct {
	httpHandle
	ctx             context.Context
	stop            context.CancelFunc
	serviceDone     chan struct{}
	client          *broker.Client
	processing      *processing.Module
	shutdownTimeout time.Duration
}

type moduleSet struct {
	identity   *identity.Module
	market     *market.Module
	processing *processing.Module
}

func wire(logger *slog.Logger) *wiredService {
	cfg, err := config.Load()
	if err != nil {
		fatal(logger, "config load failed", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	client, producerHealth := setupBroker(cfg, logger)
	modules := buildModules(ctx, cfg, logger, client)

	registry := health.NewRegistry(healthCheckers(&modules, producerHealth)...)
	handle := startHTTPServer(cfg, logger, registry)

	registered := setupIdentity(cfg, logger)
	modules.processing.Assemble(registered)

	return &wiredService{
		httpHandle:      handle,
		ctx:             ctx,
		stop:            stop,
		serviceDone:     runServiceAsync(ctx, &modules, registered, logger),
		client:          client,
		processing:      modules.processing,
		shutdownTimeout: shutdownTimeout,
	}
}

func buildModules(ctx context.Context, cfg config.Config, logger *slog.Logger, client *broker.Client) moduleSet {
	fatalFunc := func(message string, err error) { fatal(logger, message, err) }

	marketModule := market.New(market.Config{CandleTopic: cfg.CandleTopic}, market.Deps{
		Logger: logger, Opener: client, Fatal: fatalFunc,
	})

	return moduleSet{
		market: marketModule,
		identity: identity.New(identityConfig(cfg), identity.Deps{
			Logger: logger, Opener: client, Publisher: client.Producer(),
			Clock: clock.System(), IDs: ids.SystemSource{}, Fatal: fatalFunc,
		}),
		processing: processing.New(ctx, processingConfig(cfg), processing.Deps{
			Logger: logger, Opener: client, Publisher: client.Producer(),
			Sequence: marketModule.Stats(), Clock: clock.System(), Fatal: fatalFunc,
		}),
	}
}

func healthCheckers(modules *moduleSet, producerHealth health.Checker) []health.Checker {
	checkers := []health.Checker{
		modules.identity.RegistrationHealth(),
		producerHealth,
		modules.identity.RegistrationReaderHealth(),
	}
	checkers = append(checkers, modules.market.HealthCheckers()...)

	return append(checkers, modules.processing.HealthCheckers()...)
}

func runServiceAsync(
	ctx context.Context, modules *moduleSet, account identity.Identity, logger *slog.Logger,
) chan struct{} {
	service := &app.Service{
		Logger: logger,
		Registrar: app.RegistrarFunc(func(ctx context.Context) (identity.RegistrationResult, error) {
			return modules.identity.Register(ctx, account)
		}),
		OnRegistered: []app.Runner{
			modules.identity.Heartbeat(account, identity.HeartbeatCounters{
				Candles:         modules.market.Stats(),
				Recommendations: modules.processing,
			}),
			app.RunnerFunc(func(runCtx context.Context) {
				modules.market.Run(runCtx, modules.processing.CandleHandler())
			}),
			app.RunnerFunc(modules.processing.RunResults),
		},
	}

	serviceDone := make(chan struct{})

	go func() {
		defer close(serviceDone)

		if modules.processing.Prepare(ctx) {
			service.Run(ctx)
		}
	}()

	return serviceDone
}

func startHTTPServer(cfg config.Config, logger *slog.Logger, registry *health.Registry) httpHandle {
	handle := httpHandle{
		server:   httpserver.New(":"+cfg.Port, cfg.ServiceName, cfg.ServiceVersion, registry),
		serveErr: make(chan error, 1),
	}

	go func() {
		logger.Info("service listening", "service", cfg.ServiceName, "port", cfg.Port)

		handle.serveErr <- handle.server.ListenAndServe()
	}()

	return handle
}
