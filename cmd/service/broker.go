package main

import (
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const producerBatchTimeout = 10 * time.Millisecond

func setupBroker(cfg config.Config, logger *slog.Logger) (*broker.Client, health.Checker) {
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

	producerHealth := broker.NewLivenessChecker("kafka-producer")

	producer := broker.NewKafkaProducer(broker.ProducerParams{
		Brokers:      cfg.KafkaBootstrapServers,
		Transport:    transport,
		Logger:       logger,
		Liveness:     producerHealth,
		BatchTimeout: producerBatchTimeout,
	})

	client := broker.NewClient(broker.ClientParams{
		Brokers:  cfg.KafkaBootstrapServers,
		GroupID:  cfg.KafkaGroupID,
		Dialer:   dialer,
		Producer: producer,
		Logger:   logger,
	})

	return client, producerHealth
}
