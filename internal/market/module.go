package market

import (
	"context"
	"errors"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const (
	candleGroupSuffix  = "candles"
	candleReaderHealth = "candle-reader"
	reservedHandlers   = 2
)

type Module struct {
	cfg      Config
	deps     Deps
	stats    *candles.Stats
	liveness *broker.LivenessChecker
}

func New(cfg Config, deps Deps) *Module {
	return &Module{
		cfg:      cfg,
		deps:     deps,
		stats:    candles.NewStats(),
		liveness: broker.NewLivenessChecker(candleReaderHealth),
	}
}

func (m *Module) Stats() CandleStats {
	return m.stats
}

func (m *Module) HealthCheckers() []health.Checker {
	return []health.Checker{m.liveness}
}

func (m *Module) Run(ctx context.Context, handlers ...CandleHandler) {
	reader, err := m.deps.Opener.OpenConsumer(ctx, broker.ConsumerSpec{
		Topic:       m.cfg.CandleTopic,
		GroupSuffix: candleGroupSuffix,
		StartOffset: broker.FirstOffset,
		Liveness:    m.liveness,
	})
	if errors.Is(err, broker.ErrClosed) {
		return
	}

	if err != nil {
		if ctx.Err() == nil {
			m.deps.Fatal("candle reader setup failed", err)
		}

		return
	}

	source, err := messaging.NewCandleSource(reader, m.deps.Logger)
	if err != nil {
		m.deps.Fatal("candle source setup failed", err)

		return
	}

	candles.New(source, m.deps.Logger, m.chain(handlers)...).Run(ctx)
}

func (m *Module) chain(external []CandleHandler) []candles.Handler {
	chain := make([]candles.Handler, 0, len(external)+reservedHandlers)

	chain = append(chain, m.stats)
	for _, handler := range external {
		chain = append(chain, handler)
	}

	return append(chain, candles.LogHandler{Logger: m.deps.Logger})
}
