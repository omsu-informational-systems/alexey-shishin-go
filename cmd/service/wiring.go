package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/app"
	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/heartbeat"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/httpserver"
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
	readers         *closerSet
	producer        *broker.KafkaProducer
	persistence     *storage
	shutdownTimeout time.Duration
}

type registrarWiring struct {
	cfg                        config.Config
	logger                     *slog.Logger
	dialer                     *kafka.Dialer
	producer                   *broker.KafkaProducer
	envelopeFactory            events.EnvelopeFactory
	identity                   account.Identity
	idSource                   ids.SystemSource
	registrationHealth         *registration.HealthChecker
	registrationReaderLiveness *broker.LivenessChecker
	readers                    *closerSet
}

func (w *registrarWiring) register(ctx context.Context) (registration.Result, error) {
	registrationReader, err := broker.NewKafkaConsumer(ctx, broker.ConsumerParams{
		Brokers:     w.cfg.KafkaBootstrapServers,
		Topic:       w.cfg.TopicRegistrationResult,
		GroupID:     broker.GroupID(w.cfg.KafkaGroupID, "registration"),
		Dialer:      w.dialer,
		Logger:      w.logger,
		Liveness:    w.registrationReaderLiveness,
		StartOffset: broker.FirstOffset,
	})
	if err != nil {
		if ctx.Err() == nil {
			fatal(w.logger, "registration result reader setup failed", err)
		}

		return registration.Result{}, err
	}

	if !w.readers.Add(registrationReader) {
		return registration.Result{}, context.Canceled
	}
	defer func() { _ = registrationReader.Close() }()

	return w.runFlow(ctx, registrationReader)
}

func (w *registrarWiring) runFlow(
	ctx context.Context,
	registrationReader *broker.KafkaConsumer,
) (registration.Result, error) {
	registrationPublisher, err := messaging.NewRegistrationPublisher(w.producer, w.envelopeFactory)
	if err != nil {
		fatal(w.logger, "registration publisher setup failed", err)
	}

	registrationSource, err := messaging.NewRegistrationSource(registrationReader, w.logger)
	if err != nil {
		fatal(w.logger, "registration source setup failed", err)
	}

	flow := &registration.Flow{
		Producer:     registrationPublisher,
		Consumer:     registrationSource,
		Identity:     w.identity,
		RequestTopic: w.cfg.TopicRegistrationRequest,
		ResultTopic:  w.cfg.TopicRegistrationResult,
		Health:       w.registrationHealth,
		Logger:       w.logger,
		Clock:        clock.System(),
		IDs:          w.idSource,
	}

	return flow.Run(ctx)
}

type candleWiring struct {
	cfg                  config.Config
	logger               *slog.Logger
	dialer               *kafka.Dialer
	candleReaderLiveness *broker.LivenessChecker
	readers              *closerSet
	stats                *candles.Stats
	retryingHandler      *ledger.RetryingHandler
}

func (w *candleWiring) run(ctx context.Context) {
	candleReader, err := broker.NewKafkaConsumer(ctx, broker.ConsumerParams{
		Brokers:     w.cfg.KafkaBootstrapServers,
		Topic:       w.cfg.CandleTopic,
		GroupID:     broker.GroupID(w.cfg.KafkaGroupID, "candles"),
		Dialer:      w.dialer,
		Logger:      w.logger,
		Liveness:    w.candleReaderLiveness,
		StartOffset: broker.FirstOffset,
	})
	if err != nil {
		if ctx.Err() == nil {
			fatal(w.logger, "candle reader setup failed", err)
		}

		return
	}

	if !w.readers.Add(candleReader) {
		return
	}

	candleSource, err := messaging.NewCandleSource(candleReader, w.logger)
	if err != nil {
		fatal(w.logger, "candle source setup failed", err)
	}

	candles.New(candleSource, w.logger, w.stats, w.retryingHandler, candles.LogHandler{Logger: w.logger}).Run(ctx)
}

type brokerWiring struct {
	dialer                     *kafka.Dialer
	producer                   *broker.KafkaProducer
	producerLiveness           *broker.LivenessChecker
	registrationReaderLiveness *broker.LivenessChecker
	candleReaderLiveness       *broker.LivenessChecker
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

	return brokerWiring{
		dialer:                     dialer,
		producer:                   producer,
		producerLiveness:           producerLiveness,
		registrationReaderLiveness: broker.NewLivenessChecker("registration-reader"),
		candleReaderLiveness:       broker.NewLivenessChecker("candle-reader"),
	}
}

type strategyWiring struct {
	stats                 *candles.Stats
	recommendationHandler *strategy.Handler
	retryingHandler       *ledger.RetryingHandler
	restorer              *ledger.Restorer
}

func buildStrategyStack(
	cfg config.Config,
	logger *slog.Logger,
	persistence *storage,
	identity account.Identity,
	recommendationPublisher strategy.RecommendationPublisher,
) strategyWiring {
	stats := candles.NewStats()
	vwapReversion := newVWAPReversion(cfg.VWAP, logger)
	seriesSync := ledger.NewSeriesSync(vwapReversion, persistence.store, logger)
	recommendationHandler := &strategy.Handler{
		Strategy:  strategy.NewContractGuard(vwapReversion, logger),
		Publisher: recommendationPublisher,
		Clock:     strategy.ClockFunc(time.Now),
		Identity:  identity,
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

func setupIdentity(cfg config.Config, logger *slog.Logger) account.Identity {
	identity, err := account.NewIdentity(account.IdentitySpec{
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

	return identity
}

func setupStrategyDeps(
	cfg config.Config,
	logger *slog.Logger,
	persistence *storage,
	brokerDeps brokerWiring,
	identity account.Identity,
) strategyWiring {
	recommendationPublisher, err := messaging.NewRecommendationPublisher(brokerDeps.producer, identity)
	if err != nil {
		fatal(logger, "recommendation publisher setup failed", err)
	}

	return buildStrategyStack(cfg, logger, persistence, identity, recommendationPublisher)
}

type readerDeps struct {
	registrar *registrarWiring
	candle    *candleWiring
	result    *resultWiring
}

type serviceAssembly struct {
	readerDeps readerDeps
	service    *app.Service
}

func buildReaderDeps(
	cfg config.Config,
	logger *slog.Logger,
	idSource ids.SystemSource,
	envelopeFactory events.EnvelopeFactory,
	identity account.Identity,
	registrationHealth *registration.HealthChecker,
	brokerDeps brokerWiring,
	strategyDeps strategyWiring,
	readers *closerSet,
) readerDeps {
	registrarDeps := &registrarWiring{
		cfg:                        cfg,
		logger:                     logger,
		dialer:                     brokerDeps.dialer,
		producer:                   brokerDeps.producer,
		envelopeFactory:            envelopeFactory,
		identity:                   identity,
		idSource:                   idSource,
		registrationHealth:         registrationHealth,
		registrationReaderLiveness: brokerDeps.registrationReaderLiveness,
		readers:                    readers,
	}

	candleDeps := &candleWiring{
		cfg:                  cfg,
		logger:               logger,
		dialer:               brokerDeps.dialer,
		candleReaderLiveness: brokerDeps.candleReaderLiveness,
		readers:              readers,
		stats:                strategyDeps.stats,
		retryingHandler:      strategyDeps.retryingHandler,
	}

	resultDeps := newResultWiring(cfg, logger, brokerDeps.dialer, identity, readers)

	return readerDeps{registrar: registrarDeps, candle: candleDeps, result: resultDeps}
}

func buildHeartbeatService(
	cfg config.Config,
	logger *slog.Logger,
	idSource ids.SystemSource,
	envelopeFactory events.EnvelopeFactory,
	identity account.Identity,
	brokerDeps brokerWiring,
	strategyDeps strategyWiring,
	deps readerDeps,
) *app.Service {
	return &app.Service{
		Logger:    logger,
		Registrar: app.RegistrarFunc(deps.registrar.register),
		OnRegistered: []app.Runner{
			&heartbeat.Heartbeat{
				Producer:        brokerDeps.producer,
				Topic:           cfg.TopicHeartbeat,
				Identity:        identity,
				InstanceID:      idSource.NewID(),
				StartedAt:       time.Now().UTC(),
				Candles:         strategyDeps.stats,
				Recommendations: strategyDeps.recommendationHandler,
				Metadata:        map[string]string{"appVersion": cfg.ServiceVersion},
				Logger:          logger,
				Clock:           clock.System(),
				Envelopes:       envelopeFactory,
				IDs:             idSource,
			},
			app.RunnerFunc(deps.candle.run),
			app.RunnerFunc(deps.result.run),
		},
	}
}

func assembleService(
	cfg config.Config,
	logger *slog.Logger,
	idSource ids.SystemSource,
	envelopeFactory events.EnvelopeFactory,
	identity account.Identity,
	registrationHealth *registration.HealthChecker,
	brokerDeps brokerWiring,
	strategyDeps strategyWiring,
	readers *closerSet,
) serviceAssembly {
	deps := buildReaderDeps(
		cfg, logger, idSource, envelopeFactory, identity, registrationHealth, brokerDeps, strategyDeps, readers,
	)

	service := buildHeartbeatService(
		cfg, logger, idSource, envelopeFactory, identity, brokerDeps, strategyDeps, deps,
	)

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
	cfg                config.Config
	ctx                context.Context
	stop               context.CancelFunc
	idSource           ids.SystemSource
	envelopeFactory    events.EnvelopeFactory
	registrationHealth *registration.HealthChecker
	persistence        *storage
	brokerDeps         brokerWiring
	httpServer         httpServerHandle
}

func setupCore(logger *slog.Logger) coreWiring {
	cfg, err := config.Load()
	if err != nil {
		fatal(logger, "config load failed", err)
	}

	registrationHealth := registration.NewHealthChecker()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	idSource := ids.SystemSource{}
	envelopeFactory := events.EnvelopeFactory{Clock: clock.System(), IDs: idSource}

	persistence := openStorage(ctx, cfg.Postgres, logger)
	brokerDeps := setupBroker(cfg, logger)

	registry := health.NewRegistry(
		registrationHealth,
		brokerDeps.producerLiveness,
		brokerDeps.registrationReaderLiveness,
		brokerDeps.candleReaderLiveness,
		persistence.healthChecker(),
	)
	httpServer := startHTTPServer(cfg, logger, registry)

	return coreWiring{
		cfg:                cfg,
		ctx:                ctx,
		stop:               stop,
		idSource:           idSource,
		envelopeFactory:    envelopeFactory,
		registrationHealth: registrationHealth,
		persistence:        persistence,
		brokerDeps:         brokerDeps,
		httpServer:         httpServer,
	}
}

func wire(logger *slog.Logger) *wiredService {
	core := setupCore(logger)

	identity := setupIdentity(core.cfg, logger)
	strategyDeps := setupStrategyDeps(core.cfg, logger, core.persistence, core.brokerDeps, identity)
	readers := &closerSet{logger: logger}

	assembly := assembleService(
		core.cfg, logger, core.idSource, core.envelopeFactory, identity,
		core.registrationHealth, core.brokerDeps, strategyDeps, readers,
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
