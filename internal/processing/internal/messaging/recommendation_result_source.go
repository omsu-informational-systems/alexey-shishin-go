package messaging

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationresult"
)

type rawRecommendationResultReader interface {
	Fetch(ctx context.Context) (broker.Message, error)
	Commit(ctx context.Context, msg broker.Message) error
}

type RecommendationResultSource struct {
	Consumer rawRecommendationResultReader
}

func NewRecommendationResultSource(consumer rawRecommendationResultReader) (*RecommendationResultSource, error) {
	if consumer == nil {
		return nil, errors.New("messaging: recommendation result source requires a consumer")
	}

	return &RecommendationResultSource{Consumer: consumer}, nil
}

func (s *RecommendationResultSource) Fetch(ctx context.Context) (recommendationresult.Delivery, error) {
	msg, err := s.Consumer.Fetch(ctx)
	if err != nil {
		return recommendationresult.Delivery{}, err
	}

	return s.decode(&msg), nil
}

func (s *RecommendationResultSource) decode(msg *broker.Message) recommendationresult.Delivery {
	commit := func(ctx context.Context) error { return s.Consumer.Commit(ctx, *msg) }

	result, ok := resultOfMessage(msg.Value)
	if !ok {
		return recommendationresult.NewSkippedDelivery(commit)
	}

	return recommendationresult.NewReceivedDelivery(result, commit)
}

func resultOfMessage(value []byte) (recommendationresult.Result, bool) {
	var envelope events.Envelope
	if err := json.Unmarshal(value, &envelope); err != nil {
		return recommendationresult.Result{}, false
	}

	if envelope.EventType != recommendationevents.EventTypeRecommendationResult {
		return recommendationresult.Result{}, false
	}

	var payload recommendationevents.RecommendationResultPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		return recommendationresult.Result{}, false
	}

	result, err := recommendationresult.NewResult(resultSpecOf(&envelope, &payload))
	if err != nil {
		return recommendationresult.Result{}, false
	}

	return result, true
}

func resultSpecOf(
	envelope *events.Envelope, payload *recommendationevents.RecommendationResultPayload,
) recommendationresult.ResultSpec {
	causationID := ""
	if envelope.CausationID != nil {
		causationID = *envelope.CausationID
	}

	return recommendationresult.ResultSpec{
		EventID:          envelope.EventID,
		CausationID:      causationID,
		RecommendationID: payload.RecommendationID,
		SourceEventID:    payload.SourceEventID,
		RunID:            payload.RunID,
		AccountID:        payload.AccountID,
		StrategyID:       payload.StrategyID,
		Ticker:           payload.Instrument,
		SequenceNumber:   payload.SequenceNumber,
		Status:           recommendationresult.Status(payload.RecommendationStatus),
		StatusReason:     payload.StatusReason,
		AccountSignal:    payload.AccountSignal,
		Execution:        executionOf(payload.AccountExecution),
	}
}

func executionOf(wire *recommendationevents.AccountExecution) *recommendationresult.Execution {
	if wire == nil {
		return nil
	}

	execution := recommendationresult.NewExecution(
		recommendationresult.ExecutionStatus(wire.Status), wire.Side, wire.Quantity,
	)

	return &execution
}
