package strategy

import (
	"context"
	"errors"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

var ErrAlreadyRecorded = errors.New("strategy: candle already recorded")

type PriorStatus int

const (
	PriorNone PriorStatus = iota
	PriorObserved
	PriorPending
	PriorPublished
)

type Prior struct {
	Status         PriorStatus
	Recommendation Recommendation
}

type processingJournal interface {
	Prior(ctx context.Context, cc market.CandleClosed) (Prior, error)
	Record(ctx context.Context, cc market.CandleClosed, recommendation Recommendation) error
	MarkPublished(ctx context.Context, sourceEventID string) error
}

const journalSegmentTimeout = 8 * time.Second

type journalProtocol interface {
	processingJournal
	segmentContext(ctx context.Context) (context.Context, context.CancelFunc)
}

type noJournal struct{}

func (noJournal) Prior(context.Context, market.CandleClosed) (Prior, error) {
	return Prior{Status: PriorNone}, nil
}

func (noJournal) Record(context.Context, market.CandleClosed, Recommendation) error {
	return nil
}

func (noJournal) MarkPublished(context.Context, string) error {
	return nil
}

func (noJournal) segmentContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return ctx, func() {}
}

type durableJournal struct {
	processingJournal
}

func (durableJournal) segmentContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), journalSegmentTimeout)
}
