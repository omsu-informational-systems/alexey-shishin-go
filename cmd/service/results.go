package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/recommendationresult"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/messaging"
)

const (
	recommendationResultGroupSuffix = "recommendation-results"
	recommendationResultCommitEvery = 2 * time.Second
)

type resultWiring struct {
	cfg        config.Config
	logger     *slog.Logger
	opener     broker.ConsumerOpener
	registered identity.Identity
}

func newResultWiring(
	cfg config.Config,
	logger *slog.Logger,
	opener broker.ConsumerOpener,
	registered identity.Identity,
) *resultWiring {
	return &resultWiring{cfg: cfg, logger: logger, opener: opener, registered: registered}
}

func (w *resultWiring) run(ctx context.Context) {
	resultReader, err := w.opener.OpenConsumer(ctx, broker.ConsumerSpec{
		Topic:          w.cfg.TopicRecommendationResult,
		GroupSuffix:    recommendationResultGroupSuffix,
		StartOffset:    broker.LastOffset,
		CommitInterval: recommendationResultCommitEvery,
	})
	if errors.Is(err, broker.ErrClosed) {
		return
	}

	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("recommendation result reader setup failed", "error", err.Error())
		}

		return
	}

	resultSource, err := messaging.NewRecommendationResultSource(resultReader)
	if err != nil {
		w.logger.Error("recommendation result source setup failed", "error", err.Error())

		return
	}

	consumer := &recommendationresult.Consumer{
		Source:   resultSource,
		Identity: w.registered,
		Logger:   w.logger,
		Clock:    clock.System(),
	}

	consumer.Run(ctx)
}
