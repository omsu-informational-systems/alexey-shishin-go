package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/app"
	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/heartbeat"
	"github.com/omsu-informational-systems/alexey-shishin/internal/httpserver"
	"github.com/omsu-informational-systems/alexey-shishin/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

const shutdownTimeout = 10 * time.Second

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.Load()
	if err != nil {
		fatal(logger, "config load failed", err)
	}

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
	registrationReaderLiveness := broker.NewLivenessChecker("registration-reader")
	candleReaderLiveness := broker.NewLivenessChecker("candle-reader")
	registrationHealth := registration.NewHealthChecker()

	registry := health.NewRegistry(registrationHealth, producerLiveness, registrationReaderLiveness, candleReaderLiveness)
	srv := httpserver.New(":"+cfg.Port, cfg.ServiceName, cfg.ServiceVersion, registry)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		logger.Info("service listening", "service", cfg.ServiceName, "port", cfg.Port)
		serveErr <- srv.ListenAndServe()
	}()

	producer := broker.NewKafkaProducer(broker.ProducerParams{
		Brokers:      cfg.KafkaBootstrapServers,
		Transport:    transport,
		Logger:       logger,
		Liveness:     producerLiveness,
		BatchTimeout: 10 * time.Millisecond,
	})

	identity := account.Identity{
		SecretKey:    cfg.AccountSecretKey,
		AccountID:    cfg.AccountID,
		AccountName:  cfg.AccountName,
		GroupID:      cfg.GroupID,
		StrategyID:   cfg.StrategyID,
		StrategyName: cfg.StrategyName,
		ServiceName:  cfg.ServiceName,
		Description:  cfg.Description,
	}

	stats := candles.NewStats()
	vwapReversion := newVWAPReversion(cfg.VWAP, logger)
	recommendationHandler := &strategy.Handler{
		Strategy:  strategy.NewContractGuard(vwapReversion, logger),
		Publisher: producer,
		Clock:     strategy.ClockFunc(time.Now),
		Identity:  identity,
		Topic:     cfg.TopicRecommendationCreated,
		Logger:    logger,
	}
	freshnessGuard := &strategy.FreshnessGuard{
		Next:    recommendationHandler,
		MaxAge:  cfg.RecommendationMaxCandleAge,
		Clock:   strategy.ClockFunc(time.Now),
		Logger:  logger,
		OnStale: vwapReversion,
	}
	readers := &closerSet{logger: logger}

	service := &app.Service{
		Logger: logger,
		Registrar: app.RegistrarFunc(func(ctx context.Context) (registration.Result, error) {
			registrationReader, err := broker.NewKafkaConsumer(ctx, broker.ConsumerParams{
				Brokers:  cfg.KafkaBootstrapServers,
				Topic:    cfg.TopicRegistrationResult,
				GroupID:  broker.GroupID(cfg.KafkaGroupID, "registration"),
				Dialer:   dialer,
				Logger:   logger,
				Liveness: registrationReaderLiveness,
			})
			if err != nil {
				if ctx.Err() == nil {
					fatal(logger, "registration result reader setup failed", err)
				}
				return registration.Result{}, err
			}
			if !readers.Add(registrationReader) {
				return registration.Result{}, context.Canceled
			}
			defer registrationReader.Close()

			flow := &registration.Flow{
				Producer:     producer,
				Consumer:     registrationReader,
				Identity:     identity,
				RequestTopic: cfg.TopicRegistrationRequest,
				ResultTopic:  cfg.TopicRegistrationResult,
				Health:       registrationHealth,
				Logger:       logger,
			}
			return flow.Run(ctx)
		}),
		OnRegistered: []app.Runner{
			&heartbeat.Heartbeat{
				Producer:        producer,
				Topic:           cfg.TopicHeartbeat,
				Identity:        identity,
				InstanceID:      events.NewUUIDv4(),
				StartedAt:       time.Now().UTC(),
				Candles:         stats,
				Recommendations: recommendationHandler,
				Metadata:        map[string]string{"appVersion": cfg.ServiceVersion},
				Logger:          logger,
			},
			app.RunnerFunc(func(ctx context.Context) {
				candleReader, err := broker.NewKafkaConsumer(ctx, broker.ConsumerParams{
					Brokers:  cfg.KafkaBootstrapServers,
					Topic:    cfg.CandleTopic,
					GroupID:  broker.GroupID(cfg.KafkaGroupID, "candles"),
					Dialer:   dialer,
					Logger:   logger,
					Liveness: candleReaderLiveness,
				})
				if err != nil {
					if ctx.Err() == nil {
						fatal(logger, "candle reader setup failed", err)
					}
					return
				}
				if !readers.Add(candleReader) {
					return
				}
				candles.New(candleReader, logger, stats, freshnessGuard, candles.LogHandler{Logger: logger}).Run(ctx)
			}),
		},
	}

	serviceDone := make(chan struct{})
	go func() {
		defer close(serviceDone)
		service.Run(ctx)
	}()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			fatal(logger, "server failed", err)
		}
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining connections")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			fatal(logger, "graceful shutdown failed", err)
		}
		logger.Info("shutdown complete")
	}

	stop()

	select {
	case <-serviceDone:
	case <-time.After(shutdownTimeout):
		logger.Warn("background tasks did not stop in time", "timeout", shutdownTimeout.String())
	}

	readers.CloseAll()
	if err := producer.Close(); err != nil {
		logger.Error("producer close failed", "error", err.Error())
	}

	os.Exit(0)
}
