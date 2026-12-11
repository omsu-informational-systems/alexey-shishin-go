package main

import (
	"context"
	"log/slog"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/recommendationresult"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/messaging"
)

const (
	recommendationResultGroupSuffix = "recommendation-results"
	recommendationResultCommitEvery = 2 * time.Second
)

type resultWiring struct {
	cfg      config.Config
	logger   *slog.Logger
	dialer   *kafka.Dialer
	identity account.Identity
	readers  *closerSet
}

func newResultWiring(
	cfg config.Config,
	logger *slog.Logger,
	dialer *kafka.Dialer,
	identity account.Identity,
	readers *closerSet,
) *resultWiring {
	return &resultWiring{cfg: cfg, logger: logger, dialer: dialer, identity: identity, readers: readers}
}

func (w *resultWiring) run(ctx context.Context) {
	resultReader, err := broker.NewKafkaConsumer(ctx, broker.ConsumerParams{
		Brokers:        w.cfg.KafkaBootstrapServers,
		Topic:          w.cfg.TopicRecommendationResult,
		GroupID:        broker.GroupID(w.cfg.KafkaGroupID, recommendationResultGroupSuffix),
		Dialer:         w.dialer,
		Logger:         w.logger,
		StartOffset:    broker.LastOffset,
		CommitInterval: recommendationResultCommitEvery,
	})
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("recommendation result reader setup failed", "error", err.Error())
		}

		return
	}

	if !w.readers.Add(resultReader) {
		return
	}

	resultSource, err := messaging.NewRecommendationResultSource(resultReader)
	if err != nil {
		w.logger.Error("recommendation result source setup failed", "error", err.Error())

		return
	}

	consumer := &recommendationresult.Consumer{
		Source:   resultSource,
		Identity: w.identity,
		Logger:   w.logger,
		Clock:    clock.System(),
	}

	consumer.Run(ctx)
}
