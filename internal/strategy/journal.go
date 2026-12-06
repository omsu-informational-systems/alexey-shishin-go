package strategy

import (
	"context"
	"errors"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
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
	Recommendation events.Envelope
}

type processingJournal interface {
	Prior(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) (Prior, error)
	Record(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload, recommendation events.Envelope) error
	MarkPublished(ctx context.Context, sourceEventID string) error
}

const journalSegmentTimeout = 8 * time.Second

type journalProtocol interface {
	processingJournal
	segmentContext(ctx context.Context) (context.Context, context.CancelFunc)
}

type noJournal struct{}

func (noJournal) Prior(context.Context, events.Envelope, events.CandleClosedPayload) (Prior, error) {
	return Prior{Status: PriorNone}, nil
}

func (noJournal) Record(context.Context, events.Envelope, events.CandleClosedPayload, events.Envelope) error {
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

func (j durableJournal) Record(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload, recommendation events.Envelope) error {
	return j.processingJournal.Record(ctx, env, payload, withoutSecretKey(recommendation))
}

func (durableJournal) segmentContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), journalSegmentTimeout)
}

func withoutSecretKey(envelope events.Envelope) events.Envelope {
	payload, ok := envelope.Payload.(events.RecommendationCreatedPayload)
	if !ok {
		return envelope
	}
	payload.SecretKey = ""
	envelope.Payload = payload
	return envelope
}
