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
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/httpserver"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/messaging"
)

const producerBatchTimeout = 10 * time.Millisecond

type wiredService struct {
	logger          *slog.Logger
	server          *http.Server
	serveErr        chan error
	ctx             context.Context
	stop            context.CancelFunc
	serviceDone     chan struct{}
	readers         clientReaders
	producer        *broker.KafkaProducer
	persistence     *storage
	shutdownTimeout time.Duration
}

type candleRunner struct {
	module  *market.Module
	handler market.CandleHandler
}

func (r candleRunner) run(ctx context.Context) {
	r.module.Run(ctx, r.handler)
}

type clientReaders struct {
	client *broker.Client
}

func (r clientReaders) CloseAll() {
	r.client.CloseConsumers()
}

type brokerWiring struct {
	client           *broker.Client
	producer         *broker.KafkaProducer
	producerLiveness *broker.LivenessChecker
}

func setupBroker(cfg config.Config, logger *slog.Logger) brokerWiring {
	creds := broker.Credentials{
		Brokers:  cfg.KafkaBootstrapServers,
		Username: cfg.KafkaUsername,
		Password: cfg.KafkaPassword,
	}

	dialer, err := broker.NewDialer(creds)
	if err != nil {
		fatal(logger, "broker dialer setup failed", err)
	}

	transport, err := broker.NewTransport(creds)
	if err != nil {
		fatal(logger, "broker transport setup failed", err)
	}

	producerLiveness := broker.NewLivenessChecker("kafka-producer")

	producer := broker.NewKafkaProducer(broker.ProducerParams{
		Brokers:      cfg.KafkaBootstrapServers,
		Transport:    transport,
		Logger:       logger,
		Liveness:     producerLiveness,
		BatchTimeout: producerBatchTimeout,
	})

	client := broker.NewClient(broker.ClientParams{
		Brokers:  cfg.KafkaBootstrapServers,
		GroupID:  cfg.KafkaGroupID,
		Dialer:   dialer,
		Producer: producer,
		Logger:   logger,
	})

	return brokerWiring{
		client:           client,
		producer:         producer,
		producerLiveness: producerLiveness,
	}
}

type strategyWiring struct {
	stats                 market.CandleStats
	recommendationHandler *strategy.Handler
	retryingHandler       *ledger.RetryingHandler
	restorer              *ledger.Restorer
}

func buildStrategyStack(
	cfg config.Config,
	logger *slog.Logger,
	persistence *storage,
	registered identity.Identity,
	stats market.CandleStats,
	recommendationPublisher strategy.RecommendationPublisher,
) strategyWiring {
	vwapReversion := newVWAPReversion(cfg.VWAP, logger)
	seriesSync := ledger.NewSeriesSync(vwapReversion, persistence.store, logger)
	recommendationHandler := &strategy.Handler{
		Strategy:  strategy.NewContractGuard(vwapReversion, logger),
		Publisher: recommendationPublisher,
		Clock:     strategy.ClockFunc(time.Now),
		Identity:  registered,
		Topic:     cfg.TopicRecommendationCreated,
		Logger:    logger,
		Journal:   ledger.NewJournal(persistence.store, vwapReversion, seriesSync),
	}
	freshnessGuard := &strategy.FreshnessGuard{
		Next:    recommendationHandler,
		MaxAge:  cfg.RecommendationMaxCandleAge,
		Clock:   strategy.ClockFunc(time.Now),
		Logger:  logger,
		OnStale: ledger.NewStaleRecorder(persistence.store, vwapReversion, seriesSync, logger),
	}

	return strategyWiring{
		stats:                 stats,
		recommendationHandler: recommendationHandler,
		retryingHandler:       &ledger.RetryingHandler{Next: freshnessGuard, Logger: logger},
		restorer: &ledger.Restorer{
			Store:    persistence.store,
			State:    vwapReversion,
			Sequence: stats,
			Logger:   logger,
		},
	}
}

type httpServerHandle struct {
	server   *http.Server
	serveErr chan error
}

func startHTTPServer(
	cfg config.Config,
	logger *slog.Logger,
	registry *health.Registry,
) httpServerHandle {
	srv := httpserver.New(":"+cfg.Port, cfg.ServiceName, cfg.ServiceVersion, registry)
	errCh := make(chan error, 1)

	go func() {
		logger.Info("service listening", "service", cfg.ServiceName, "port", cfg.Port)

		errCh <- srv.ListenAndServe()
	}()

	return httpServerHandle{server: srv, serveErr: errCh}
}

func setupIdentity(cfg config.Config, logger *slog.Logger) identity.Identity {
	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    cfg.AccountSecretKey,
		AccountID:    cfg.AccountID,
		AccountName:  cfg.AccountName,
		GroupID:      cfg.GroupID,
		StrategyID:   cfg.StrategyID,
		StrategyName: cfg.StrategyName,
		ServiceName:  cfg.ServiceName,
		Description:  cfg.Description,
	})
	if err != nil {
		fatal(logger, "account identity setup failed", err)
	}

	return registered
}

func setupStrategyDeps(
	cfg config.Config,
	logger *slog.Logger,
	persistence *storage,
	brokerDeps brokerWiring,
	registered identity.Identity,
	stats market.CandleStats,
) strategyWiring {
	recommendationPublisher, err := messaging.NewRecommendationPublisher(brokerDeps.producer, registered)
	if err != nil {
		fatal(logger, "recommendation publisher setup failed", err)
	}

	return buildStrategyStack(cfg, logger, persistence, registered, stats, recommendationPublisher)
}

type readerDeps struct {
	candle candleRunner
	result *resultWiring
}

type serviceAssembly struct {
	readerDeps readerDeps
	service    *app.Service
}

func buildReaderDeps(
	cfg config.Config,
	logger *slog.Logger,
	registered identity.Identity,
	brokerDeps brokerWiring,
	marketModule *market.Module,
	strategyDeps strategyWiring,
) readerDeps {
	candleDeps := candleRunner{module: marketModule, handler: strategyDeps.retryingHandler}

	resultDeps := newResultWiring(cfg, logger, brokerDeps.client, registered)

	return readerDeps{candle: candleDeps, result: resultDeps}
}

func buildHeartbeatService(
	logger *slog.Logger,
	identityModule *identity.Module,
	strategyDeps strategyWiring,
	deps readerDeps,
) *app.Service {
	counters := identity.HeartbeatCounters{
		Candles:         strategyDeps.stats,
		Recommendations: strategyDeps.recommendationHandler,
	}

	return &app.Service{
		Logger:    logger,
		Registrar: app.RegistrarFunc(identityModule.Register),
		OnRegistered: []app.Runner{
			identityModule.Heartbeat(counters),
			app.RunnerFunc(deps.candle.run),
			app.RunnerFunc(deps.result.run),
		},
	}
}

func assembleService(
	cfg config.Config,
	logger *slog.Logger,
	registered identity.Identity,
	identityModule *identity.Module,
	brokerDeps brokerWiring,
	marketModule *market.Module,
	strategyDeps strategyWiring,
) serviceAssembly {
	deps := buildReaderDeps(cfg, logger, registered, brokerDeps, marketModule, strategyDeps)

	service := buildHeartbeatService(logger, identityModule, strategyDeps, deps)

	return serviceAssembly{readerDeps: deps, service: service}
}

func runServiceAsync(
	ctx context.Context,
	logger *slog.Logger,
	persistence *storage,
	strategyDeps strategyWiring,
	service *app.Service,
) chan struct{} {
	serviceDone := make(chan struct{})

	go func() {
		defer close(serviceDone)

		if !persistence.prepare(ctx) || !restoreState(ctx, strategyDeps.restorer, persistence.retries, logger) {
			return
		}

		service.Run(ctx)
	}()

	return serviceDone
}

type coreWiring struct {
	cfg         config.Config
	ctx         context.Context
	stop        context.CancelFunc
	registered  identity.Identity
	persistence *storage
	brokerDeps  brokerWiring
	identity    *identity.Module
	market      *market.Module
	httpServer  httpServerHandle
}

func setupCore(logger *slog.Logger) coreWiring {
	cfg, err := config.Load()
	if err != nil {
		fatal(logger, "config load failed", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	persistence := openStorage(ctx, cfg.Postgres, logger)
	brokerDeps := setupBroker(cfg, logger)
	registered := setupIdentity(cfg, logger)
	modules := setupModules(cfg, logger, brokerDeps, registered)

	registry := health.NewRegistry(healthCheckers(modules.identity, brokerDeps, modules.market, persistence)...)
	httpServer := startHTTPServer(cfg, logger, registry)

	return coreWiring{
		cfg:         cfg,
		ctx:         ctx,
		stop:        stop,
		registered:  registered,
		persistence: persistence,
		brokerDeps:  brokerDeps,
		identity:    modules.identity,
		market:      modules.market,
		httpServer:  httpServer,
	}
}

type moduleSet struct {
	identity *identity.Module
	market   *market.Module
}

func setupModules(
	cfg config.Config,
	logger *slog.Logger,
	brokerDeps brokerWiring,
	registered identity.Identity,
) moduleSet {
	fatalFunc := func(message string, err error) { fatal(logger, message, err) }

	identityModule := identity.New(identity.Config{
		RegistrationRequestTopic: cfg.TopicRegistrationRequest,
		RegistrationResultTopic:  cfg.TopicRegistrationResult,
		HeartbeatTopic:           cfg.TopicHeartbeat,
		AppVersion:               cfg.ServiceVersion,
	}, identity.Deps{
		Logger:    logger,
		Opener:    brokerDeps.client,
		Publisher: brokerDeps.client.Producer(),
		Identity:  registered,
		Clock:     clock.System(),
		IDs:       ids.SystemSource{},
		Fatal:     fatalFunc,
	})

	marketModule := market.New(market.Config{CandleTopic: cfg.CandleTopic}, market.Deps{
		Logger: logger,
		Opener: brokerDeps.client,
		Fatal:  fatalFunc,
	})

	return moduleSet{identity: identityModule, market: marketModule}
}

func healthCheckers(
	identityModule *identity.Module,
	brokerDeps brokerWiring,
	marketModule *market.Module,
	persistence *storage,
) []health.Checker {
	identityCheckers := identityModule.HealthCheckers()

	checkers := []health.Checker{identityCheckers[0], brokerDeps.producerLiveness}
	checkers = append(checkers, identityCheckers[1:]...)
	checkers = append(checkers, marketModule.HealthCheckers()...)

	return append(checkers, persistence.healthChecker())
}

func wire(logger *slog.Logger) *wiredService {
	core := setupCore(logger)

	strategyDeps := setupStrategyDeps(
		core.cfg, logger, core.persistence, core.brokerDeps, core.registered, core.market.Stats(),
	)
	readers := clientReaders{client: core.brokerDeps.client}

	assembly := assembleService(
		core.cfg, logger, core.registered, core.identity, core.brokerDeps, core.market, strategyDeps,
	)
	serviceDone := runServiceAsync(core.ctx, logger, core.persistence, strategyDeps, assembly.service)

	return &wiredService{
		logger:          logger,
		server:          core.httpServer.server,
		serveErr:        core.httpServer.serveErr,
		ctx:             core.ctx,
		stop:            core.stop,
		serviceDone:     serviceDone,
		readers:         readers,
		producer:        core.brokerDeps.producer,
		persistence:     core.persistence,
		shutdownTimeout: shutdownTimeout,
	}
}
