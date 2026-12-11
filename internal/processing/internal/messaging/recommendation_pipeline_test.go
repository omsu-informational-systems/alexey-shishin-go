package messaging_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/markettest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
)

const (
	pipelineSecretKey = "PIPELINE-SECRET-KEY"
	pipelineTopic     = "strategy.recommendation.created"
)

var pipelineNow = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

type memoryJournalStore struct {
	processed map[string]ledger.Processed
	decisions []ledger.DecisionRecord
	marked    []string
}

func newMemoryJournalStore() *memoryJournalStore {
	return &memoryJournalStore{processed: map[string]ledger.Processed{}}
}

func (s *memoryJournalStore) FindCandle(_ context.Context, sourceEventID string) (ledger.Processed, bool, error) {
	processed, found := s.processed[sourceEventID]

	return processed, found, nil
}

func (s *memoryJournalStore) SaveDecision(_ context.Context, record ledger.DecisionRecord) error {
	if _, found := s.processed[record.Candle.SourceEventID]; found {
		return ledger.ErrAlreadyRecorded
	}

	s.decisions = append(s.decisions, record)
	s.processed[record.Candle.SourceEventID] = ledger.Processed{
		Disposition:    ledger.DispositionDecided,
		Recommendation: record.Recommendation,
	}

	return nil
}

func (s *memoryJournalStore) MarkPublished(_ context.Context, sourceEventID string) error {
	s.marked = append(s.marked, sourceEventID)

	processed := s.processed[sourceEventID]
	processed.Published = true
	s.processed[sourceEventID] = processed

	return nil
}

func (*memoryJournalStore) LoadState(context.Context, market.SeriesKey) (ledger.StateRecord, bool, error) {
	return ledger.StateRecord{}, false, nil
}

type advanceCountingStrategy struct {
	inner   strategy.Strategy
	advance int
}

func (s *advanceCountingStrategy) Advance(candle market.Candle) strategy.Decision {
	s.advance++

	return s.inner.Advance(candle)
}

type candleStep interface {
	HandleCandle(ctx context.Context, cc market.CandleClosed) error
}

type nextCountingHandler struct {
	next  candleStep
	calls int
}

func (h *nextCountingHandler) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	h.calls++

	return h.next.HandleCandle(ctx, cc)
}

type recommendationPipeline struct {
	store     *memoryJournalStore
	strategy  *advanceCountingStrategy
	producer  *eventstest.Producer
	next      *nextCountingHandler
	handler   *strategy.Handler
	chain     *ledger.RetryingHandler
	logs      *bytes.Buffer
	staleSeen int
}

func newRecommendationPipeline(t *testing.T, publisherIdentity identity.Identity) *recommendationPipeline {
	t.Helper()

	reversion, err := vwap.New(vwap.Params{
		Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true,
	})
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	store := newMemoryJournalStore()
	counting := &advanceCountingStrategy{inner: reversion}
	producer := &eventstest.Producer{}
	registered := pipelineIdentity()

	handler := &strategy.Handler{
		Strategy:  counting,
		Publisher: &messaging.RecommendationPublisher{Producer: producer, Identity: publisherIdentity},
		Clock:     strategy.ClockFunc(func() time.Time { return pipelineNow }),
		Identity:  registered,
		Topic:     pipelineTopic,
		Logger:    logger,
		Journal:   ledger.NewJournal(store, reversion, ledger.NewSeriesSync(reversion, store, logger)),
	}

	pipeline := &recommendationPipeline{
		store: store, strategy: counting, producer: producer, handler: handler, logs: logs,
	}

	guard := &strategy.FreshnessGuard{
		Next:    handler,
		MaxAge:  20 * time.Second,
		Clock:   strategy.ClockFunc(func() time.Time { return pipelineNow }),
		Logger:  logger,
		OnStale: staleCounter{seen: &pipeline.staleSeen},
	}

	pipeline.next = &nextCountingHandler{next: guard}
	pipeline.chain = &ledger.RetryingHandler{Next: pipeline.next, Logger: logger}

	return pipeline
}

type staleCounter struct {
	seen *int
}

func (c staleCounter) HandleCandle(context.Context, market.CandleClosed) error {
	*c.seen++

	return nil
}

func pipelineIdentity() identity.Identity {
	return accounttest.IdentityWith(identity.IdentitySpec{SecretKey: pipelineSecretKey})
}

func misconfiguredIdentity() identity.Identity {
	return accounttest.IdentityWith(identity.IdentitySpec{SecretKey: pipelineSecretKey, ServiceName: "other-service"})
}

func freshCandle(age time.Duration) market.CandleClosed {
	return market.NewCandleClosed("candle-1", "corr-1", pipelineNow.Add(-age), markettest.Candle().Build())
}

func (p *recommendationPipeline) deliver(t *testing.T, cc market.CandleClosed) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	return p.chain.HandleCandle(ctx, cc)
}

func TestPipelinePublishesValidRecommendationOnce(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, pipelineIdentity())

	if err := p.deliver(t, freshCandle(time.Second)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.producer.Produced()) != 1 || p.handler.PublishedRecommendations() != 1 || len(p.store.marked) != 1 {
		t.Fatalf("expected one publication and one mark, got produced=%d published=%d marked=%d",
			len(p.producer.Produced()), p.handler.PublishedRecommendations(), len(p.store.marked))
	}
}

func TestPipelineRejectedRecommendationIsNotRetriedMarkedOrCounted(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, misconfiguredIdentity())

	err := p.deliver(t, freshCandle(time.Second))

	var invalid *messaging.InvalidRecommendationError
	if !errors.As(err, &invalid) {
		t.Fatalf("expected *InvalidRecommendationError, got %v", err)
	}

	if errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("a validation failure must not be classified as unavailable storage: %v", err)
	}

	if p.next.calls != 1 {
		t.Fatalf("expected the inner chain to be called once, got %d", p.next.calls)
	}

	if p.staleSeen != 0 {
		t.Fatalf("a validation failure must not reach OnStale, got %d calls", p.staleSeen)
	}

	assertNothingPublished(t, p)
}

func assertNothingPublished(t *testing.T, p *recommendationPipeline) {
	t.Helper()

	if len(p.producer.Produced()) != 0 {
		t.Fatalf("expected no Produce call, got %d", len(p.producer.Produced()))
	}

	if len(p.store.marked) != 0 {
		t.Fatalf("expected no MarkPublished call, got %v", p.store.marked)
	}

	if p.handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected the published counter to stay 0, got %d", p.handler.PublishedRecommendations())
	}
}

func TestPipelineRejectionIsLoggedAsErrorWithoutValuesOrSecret(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, misconfiguredIdentity())

	err := p.deliver(t, freshCandle(time.Second))
	if err == nil {
		t.Fatal("expected a validation error")
	}

	logged := p.logs.String()
	if !strings.Contains(logged, `"level":"ERROR"`) || !strings.Contains(logged, "recommendation publish failed") {
		t.Fatalf("expected an ERROR log about the failed publication, got %s", logged)
	}

	for _, forbidden := range []string{pipelineSecretKey, "other-service"} {
		if strings.Contains(logged, forbidden) || strings.Contains(err.Error(), forbidden) {
			t.Fatalf("log or error leaked %q:\nlog: %s\nErr: %s", forbidden, logged, err.Error())
		}
	}
}

func TestPipelineRedeliveryOfRejectedCandleIsRejectedAgainWithoutSecondAdvance(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, misconfiguredIdentity())

	for range 2 {
		var invalid *messaging.InvalidRecommendationError
		if err := p.deliver(t, freshCandle(time.Second)); !errors.As(err, &invalid) {
			t.Fatalf("expected *InvalidRecommendationError on every delivery, got %v", err)
		}
	}

	if p.strategy.advance != 1 {
		t.Fatalf("expected a single Advance across redeliveries, got %d", p.strategy.advance)
	}

	if len(p.store.decisions) != 1 {
		t.Fatalf("expected a single recorded decision, got %d", len(p.store.decisions))
	}

	assertNothingPublished(t, p)
}

func TestPipelineRepublishesStoredRecommendationWithSameIdentifiers(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, misconfiguredIdentity())
	if err := p.deliver(t, freshCandle(time.Second)); err == nil {
		t.Fatal("expected the first delivery to be rejected")
	}

	stored := p.store.decisions[0].Recommendation

	p.handler.Publisher = &messaging.RecommendationPublisher{Producer: p.producer, Identity: pipelineIdentity()}

	if err := p.deliver(t, freshCandle(time.Second)); err != nil {
		t.Fatalf("expected the redelivery to publish, got %v", err)
	}

	if len(p.producer.Produced()) != 1 {
		t.Fatalf("expected one produced envelope, got %d", len(p.producer.Produced()))
	}

	produced := p.producer.Produced()[0]
	if produced.EventID != stored.EventID {
		t.Fatalf("expected the stored eventId %q, got %q", stored.EventID, produced.EventID)
	}

	var payload recommendationevents.RecommendationCreatedPayload
	if err := produced.DecodePayload(&payload); err != nil {
		t.Fatalf("decode produced payload: %v", err)
	}

	if payload.RecommendationID != stored.RecommendationID {
		t.Fatalf("expected the stored recommendationId %q, got %q", stored.RecommendationID, payload.RecommendationID)
	}

	if p.strategy.advance != 1 {
		t.Fatalf("expected a single Advance, got %d", p.strategy.advance)
	}

	if len(p.store.marked) != 1 {
		t.Fatalf("expected one MarkPublished after the successful republish, got %d", len(p.store.marked))
	}
}

func TestPipelineStaleCandleNeverReachesValidator(t *testing.T) {
	t.Parallel()

	p := newRecommendationPipeline(t, misconfiguredIdentity())

	if err := p.deliver(t, freshCandle(time.Minute)); err != nil {
		t.Fatalf("expected the stale candle to be skipped without error, got %v", err)
	}

	if p.staleSeen != 1 {
		t.Fatalf("expected OnStale to handle the candle once, got %d", p.staleSeen)
	}

	if p.strategy.advance != 0 {
		t.Fatalf("expected no Advance for a stale candle, got %d", p.strategy.advance)
	}

	assertNothingPublished(t, p)
}
