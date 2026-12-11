package ledger_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func TestJournalRecordsDecisionStateAndRecommendationTogether(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.store.decisions) != 1 {
		t.Fatalf("expected one saved decision, got %d", len(p.store.decisions))
	}

	saved := p.store.decisions[0]
	if saved.Candle.SourceEventID != "candle-1" || saved.Candle.Disposition != ledger.DispositionDecided {
		t.Fatalf("unexpected candle record %+v", saved.Candle)
	}

	if saved.Recommendation.SourceEventID != "candle-1" || saved.Recommendation.RecommendationID == "" || saved.Recommendation.EventID == "" {
		t.Fatalf("unexpected recommendation record %+v", saved.Recommendation)
	}

	if saved.State.Key != testSeriesKey || saved.State.LastSourceEventID != "candle-1" || saved.State.LastSequenceNumber != 1 {
		t.Fatalf("unexpected state record %+v", saved.State)
	}

	if len(p.store.marked) != 1 || p.store.marked[0] != "candle-1" {
		t.Fatalf("expected MarkPublished after produce, got %v", p.store.marked)
	}
}

func TestJournalStoresEnvelopeWithoutSecretKeyAndCausationLink(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stored := p.store.decisions[0].Recommendation
	if stored.CausationID != "candle-1" || stored.SourceEventID != "candle-1" {
		t.Fatalf("expected causationId and sourceEventId to equal the candle eventId, got %q / %q", stored.CausationID, stored.SourceEventID)
	}

	if got := p.publisher.last(t).SecretKey; got != testIdentity().SecretKey() {
		t.Fatalf("expected the published envelope to carry the secretKey, got %q", got)
	}
}

func TestJournalSkipsPublishedCandleWithoutDecideOrProduce(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	published := len(p.publisher.events)
	savedStates := len(p.store.decisions)

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error on redelivery: %v", err)
	}

	if len(p.publisher.events) != published || len(p.store.decisions) != savedStates {
		t.Fatalf("expected redelivery to change nothing, got %d publications and %d decisions", len(p.publisher.events), len(p.store.decisions))
	}

	if !strings.Contains(p.logs.String(), "candle already processed") {
		t.Fatalf("expected already processed log, got %q", p.logs.String())
	}

	if p.handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", p.handler.PublishedRecommendations())
	}
}

func TestJournalRepublishesPendingRecommendationWithSameIdentifiers(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	p.publisher.err = errBoom
	if err := p.decide(t, 1, 100); !errors.Is(err, errBoom) {
		t.Fatalf("expected produce error, got %v", err)
	}

	if len(p.store.marked) != 0 {
		t.Fatalf("expected no MarkPublished after a failed produce")
	}

	p.publisher.err = nil

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error on redelivery: %v", err)
	}

	if len(p.publisher.events) != 1 {
		t.Fatalf("expected exactly one publication, got %d", len(p.publisher.events))
	}

	stored := p.store.decisions[0].Recommendation

	published := p.publisher.events[0]
	if published.EventID() != stored.EventID || published.ID() != stored.RecommendationID {
		t.Fatalf("expected the same identifiers, got %q/%q want %q/%q", published.EventID(), published.ID(), stored.EventID, stored.RecommendationID)
	}

	if got := p.publisher.last(t).SecretKey; got != testIdentity().SecretKey() {
		t.Fatalf("expected the secretKey restored from identity, got %q", got)
	}

	if len(p.store.decisions) != 1 {
		t.Fatalf("expected no second record, got %d", len(p.store.decisions))
	}

	if len(p.store.marked) != 1 {
		t.Fatalf("expected MarkPublished after republish, got %v", p.store.marked)
	}

	if p.handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", p.handler.PublishedRecommendations())
	}
}

func TestJournalSkipsObservedCandleOnFreshRedelivery(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.observe(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.publisher.events) != 0 || len(p.store.decisions) != 0 {
		t.Fatalf("expected no publication or decision for an observed candle")
	}
}

func TestJournalPriorMapsStoredRows(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	journal := ledger.NewJournal(p.store, p.reversion, p.sync)
	cc := candleOf(1, 100)

	prior, err := journal.Prior(context.Background(), cc)
	if err != nil || prior.Status != strategy.PriorPublished {
		t.Fatalf("expected published, got %+v / %v", prior, err)
	}

	p.store.processed["candle-1"] = ledger.Processed{
		Disposition:    ledger.DispositionDecided,
		Recommendation: p.store.decisions[0].Recommendation,
	}

	prior, err = journal.Prior(context.Background(), cc)
	if err != nil || prior.Status != strategy.PriorPending || prior.Recommendation.EventID() == "" {
		t.Fatalf("expected pending with the stored envelope, got %+v / %v", prior, err)
	}

	p.store.processed["candle-1"] = ledger.Processed{Disposition: ledger.DispositionObserved}

	prior, err = journal.Prior(context.Background(), cc)
	if err != nil || prior.Status != strategy.PriorObserved {
		t.Fatalf("expected observed, got %+v / %v", prior, err)
	}

	cc2 := candleOf(2, 100)

	prior, err = journal.Prior(context.Background(), cc2)
	if err != nil || prior.Status != strategy.PriorNone {
		t.Fatalf("expected none for an unknown candle, got %+v / %v", prior, err)
	}
}

func TestJournalPriorRejectsDecidedRowWithoutEnvelope(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.processed["candle-1"] = ledger.Processed{Disposition: ledger.DispositionDecided}
	cc := candleOf(1, 100)

	if _, err := ledger.NewJournal(p.store, p.reversion, p.sync).Prior(context.Background(), cc); err == nil {
		t.Fatalf("expected an error for an inconsistent row")
	}
}

func TestJournalPriorPropagatesStoreError(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.findErr = errBoom
	cc := candleOf(1, 100)

	_, err := ledger.NewJournal(p.store, p.reversion, p.sync).Prior(context.Background(), cc)

	if !errors.Is(err, errBoom) {
		t.Fatalf("expected store error, got %v", err)
	}
}

func TestJournalDuplicateRecordReturnsNilWithoutProduce(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.saveDecisionErr = ledger.ErrAlreadyRecorded

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("expected nil for a duplicate, got %v", err)
	}

	if len(p.publisher.events) != 0 {
		t.Fatalf("expected no publication for a duplicate record")
	}
}

func TestJournalRecordFailureReturnsErrorAndSkipsProduce(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.saveDecisionErr = errBoom

	err := p.decide(t, 1, 100)

	if !errors.Is(err, errBoom) {
		t.Fatalf("expected the store error, got %v", err)
	}

	if len(p.publisher.events) != 0 {
		t.Fatalf("expected no publication after a failed record")
	}
}

func TestJournalMarkFailureOnlyWarns(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.markErr = errBoom

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("expected nil when only the mark fails, got %v", err)
	}

	if len(p.publisher.events) != 1 {
		t.Fatalf("expected the recommendation to be published")
	}

	if !strings.Contains(p.logs.String(), "level=WARN") {
		t.Fatalf("expected a warn log, got %q", p.logs.String())
	}
}
