package processing

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationresult"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/startup"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap/statecodec"
)

const (
	resultGroupSuffix  = "recommendation-results"
	resultCommitEvery  = 2 * time.Second
	postgresSetupError = "postgres setup failed"
)

type Module struct {
	cfg      Config
	deps     Deps
	logger   *slog.Logger
	fatal    func(message string, err error)
	params   postgres.Params
	db       *postgres.DB
	retries  *startup.Retrier
	account  identity.Identity
	recorder *strategy.Handler
	chain    *ledger.RetryingHandler
	restorer *ledger.Restorer
}

func New(ctx context.Context, cfg Config, logger *slog.Logger, fatal func(message string, err error)) *Module {
	params := postgresParams(cfg.Postgres)

	db, err := postgres.Open(ctx, params)
	if err != nil {
		fatal(postgresSetupError, err)

		return nil
	}

	return &Module{
		cfg:     cfg,
		logger:  logger,
		fatal:   fatal,
		params:  params,
		db:      db,
		retries: startup.NewRetrier(logger),
	}
}

func postgresParams(settings PostgresSettings) postgres.Params {
	return postgres.Params{
		Host:     settings.Host,
		Port:     settings.Port,
		Database: settings.Database,
		User:     settings.User,
		Password: settings.Password,
		SSLMode:  settings.SSLMode,
	}
}

func stateCodecs() ledger.StateCodecRegistry {
	return ledger.StateCodecRegistry{
		vwap.StrategyName(): statecodec.New(),
	}
}

func (m *Module) Assemble(account identity.Identity, deps Deps) bool {
	m.account = account
	m.deps = deps

	publisher, err := messaging.NewRecommendationPublisher(deps.Publisher, account)
	if err != nil {
		m.fatal("recommendation publisher setup failed", err)

		return false
	}

	reversion, ok := m.newReversion()
	if !ok {
		return false
	}

	store := postgres.NewStore(m.db, stateCodecs())
	seriesSync := ledger.NewSeriesSync(reversion, store, m.logger)

	m.recorder = m.newRecommendationHandler(publisher, reversion, ledger.NewJournal(store, reversion, seriesSync))
	m.chain = m.newCandleChain(store, reversion, seriesSync)
	m.restorer = &ledger.Restorer{
		Store:    store,
		State:    reversion,
		Sequence: m.deps.Sequence,
		Logger:   m.logger,
	}

	return true
}

func (m *Module) newRecommendationHandler(
	publisher strategy.RecommendationPublisher,
	reversion *vwap.Reversion,
	journal *ledger.Journal,
) *strategy.Handler {
	return &strategy.Handler{
		Strategy:  strategy.NewContractGuard(reversion, m.logger),
		Publisher: publisher,
		Clock:     m.deps.Clock,
		Identity:  m.account,
		Topic:     m.cfg.RecommendationTopic,
		Logger:    m.logger,
		Journal:   journal,
	}
}

func (m *Module) newCandleChain(
	store *postgres.Store,
	reversion *vwap.Reversion,
	seriesSync *ledger.SeriesSync,
) *ledger.RetryingHandler {
	guard := &strategy.FreshnessGuard{
		Next:    m.recorder,
		MaxAge:  m.cfg.MaxCandleAge,
		Clock:   m.deps.Clock,
		Logger:  m.logger,
		OnStale: ledger.NewStaleRecorder(store, reversion, seriesSync, m.logger),
	}

	return &ledger.RetryingHandler{Next: guard, Logger: m.logger}
}

func (m *Module) newReversion() (*vwap.Reversion, bool) {
	settings := m.cfg.VWAP
	params := vwap.Params{
		Window:         settings.Window,
		MinCandles:     settings.MinCandles,
		EntryDeviation: settings.EntryDeviation,
		ExitDeviation:  settings.ExitDeviation,
		EntryLots:      settings.EntryLots,
		AllowShort:     settings.AllowShort,
	}

	reversion, err := vwap.NewWithLogger(params, m.logger)
	if err != nil {
		m.fatal("vwap strategy params invalid", err)

		return nil, false
	}

	m.logger.Info("vwap strategy configured",
		"window", params.Window,
		"minCandles", params.MinCandles,
		"entryDeviation", params.EntryDeviation,
		"exitDeviation", params.ExitDeviation,
		"entryLots", params.EntryLots,
		"allowShort", params.AllowShort,
	)

	return reversion, true
}

func (m *Module) HealthCheckers() []health.Checker {
	return []health.Checker{postgres.NewHealthChecker(m.db)}
}

func (m *Module) CandleHandler() market.CandleHandler {
	return m.chain
}

func (m *Module) PublishedRecommendations() int {
	return m.recorder.PublishedRecommendations()
}

func (m *Module) Close() {
	m.db.Close()
}

func (m *Module) Prepare(ctx context.Context) bool {
	logger := m.logger

	if !m.proceed(startup.AwaitDatabase(ctx, m.db, logger)) {
		return false
	}

	migrate := func() error { return postgres.Migrate(m.params) }
	if !m.proceed(startup.ApplyMigrations(ctx, m.retries, migrate)) {
		return false
	}

	logger.Info("database migrations applied", "target", m.params.String())

	return m.proceed(startup.RestoreState(ctx, m.retries, m.restorer))
}

func (m *Module) proceed(err error) bool {
	if err == nil {
		return true
	}

	var failure *startup.Failure
	if errors.As(err, &failure) {
		m.fatal(failure.Message, failure.Err)
	}

	return false
}

func (m *Module) RunResults(ctx context.Context) {
	reader, err := m.deps.Opener.OpenConsumer(ctx, broker.ConsumerSpec{
		Topic:          m.cfg.ResultTopic,
		GroupSuffix:    resultGroupSuffix,
		StartOffset:    broker.LastOffset,
		CommitInterval: resultCommitEvery,
	})
	if errors.Is(err, broker.ErrClosed) {
		return
	}

	if err != nil {
		m.logSetupFailure(ctx, "recommendation result reader setup failed", err)

		return
	}

	source, err := messaging.NewRecommendationResultSource(reader)
	if err != nil {
		m.logger.Error("recommendation result source setup failed", "error", err.Error())

		return
	}

	consumer := &recommendationresult.Consumer{
		Source:   source,
		Identity: m.account,
		Logger:   m.logger,
		Clock:    m.deps.Clock,
	}

	consumer.Run(ctx)
}

func (m *Module) logSetupFailure(ctx context.Context, message string, err error) {
	if ctx.Err() == nil {
		m.logger.Error(message, "error", err.Error())
	}
}
