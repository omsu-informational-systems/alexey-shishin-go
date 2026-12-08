package strategy

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type RecommendationSpec struct {
	ID             string
	EventID        string
	SourceEventID  string
	CorrelationID  string
	OccurredAt     time.Time
	ProcessingTime time.Duration
	RunID          string
	Ticker         string
	SequenceNumber int64
	AccountID      string
	StrategyID     string
	GroupID        string
	Producer       string
	Decision       Decision
}

type Recommendation struct {
	id             string
	eventID        string
	sourceEventID  string
	correlationID  string
	occurredAt     time.Time
	processingTime time.Duration
	runID          string
	ticker         string
	sequenceNumber int64
	accountID      string
	strategyID     string
	groupID        string
	producer       string
	decision       Decision
}

func validateRecommendationSpec(spec RecommendationSpec) error {
	required := []struct {
		name  string
		value string
	}{
		{"ID", spec.ID},
		{"EventID", spec.EventID},
		{"SourceEventID", spec.SourceEventID},
		{"CorrelationID", spec.CorrelationID},
		{"RunID", spec.RunID},
		{"Ticker", spec.Ticker},
		{"AccountID", spec.AccountID},
		{"StrategyID", spec.StrategyID},
		{"GroupID", spec.GroupID},
		{"Producer", spec.Producer},
	}
	for _, field := range required {
		if field.value == "" {
			return fmt.Errorf("strategy: recommendation field %s must not be empty", field.name)
		}
	}

	if spec.OccurredAt.IsZero() {
		return errors.New("strategy: recommendation occurredAt must not be zero")
	}

	if spec.ProcessingTime < 0 {
		return fmt.Errorf("strategy: recommendation processingTime negative: %s", spec.ProcessingTime)
	}

	if spec.SequenceNumber < 0 {
		return fmt.Errorf("strategy: recommendation sequenceNumber negative: %d", spec.SequenceNumber)
	}

	if spec.Decision.isZero() {
		return errors.New("strategy: recommendation decision must not be zero")
	}

	return nil
}

func NewRecommendation(spec RecommendationSpec) (Recommendation, error) {
	if err := validateRecommendationSpec(spec); err != nil {
		return Recommendation{}, err
	}

	return Recommendation{
		id:             spec.ID,
		eventID:        spec.EventID,
		sourceEventID:  spec.SourceEventID,
		correlationID:  spec.CorrelationID,
		occurredAt:     spec.OccurredAt,
		processingTime: spec.ProcessingTime,
		runID:          spec.RunID,
		ticker:         spec.Ticker,
		sequenceNumber: spec.SequenceNumber,
		accountID:      spec.AccountID,
		strategyID:     spec.StrategyID,
		groupID:        spec.GroupID,
		producer:       spec.Producer,
		decision:       spec.Decision,
	}, nil
}

func (r Recommendation) ID() string { return r.id }

func (r Recommendation) EventID() string { return r.eventID }

func (r Recommendation) SourceEventID() string { return r.sourceEventID }

func (r Recommendation) CorrelationID() string { return r.correlationID }

func (r Recommendation) CausationID() string { return r.sourceEventID }

func (r Recommendation) OccurredAt() time.Time { return r.occurredAt }

func (r Recommendation) ProcessingTime() time.Duration { return r.processingTime }

func (r Recommendation) RunID() string { return r.runID }

func (r Recommendation) Ticker() string { return r.ticker }

func (r Recommendation) SequenceNumber() int64 { return r.sequenceNumber }

func (r Recommendation) AccountID() string { return r.accountID }

func (r Recommendation) StrategyID() string { return r.strategyID }

func (r Recommendation) GroupID() string { return r.groupID }

func (r Recommendation) Producer() string { return r.producer }

func (r Recommendation) Decision() Decision { return r.decision }

type RecommendationPublisher interface {
	Publish(ctx context.Context, topic, key string, recommendation Recommendation) error
}
