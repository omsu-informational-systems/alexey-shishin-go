package recommendationresult

import (
	"errors"
	"fmt"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
)

type Status string

const StatusAccepted Status = "ACCEPTED"

type ExecutionStatus string

type Execution struct {
	status   ExecutionStatus
	side     string
	quantity int64
}

func NewExecution(status ExecutionStatus, side string, quantity int64) Execution {
	return Execution{status: status, side: side, quantity: quantity}
}

func (e Execution) Status() ExecutionStatus { return e.status }

func (e Execution) Side() string { return e.side }

func (e Execution) Quantity() int64 { return e.quantity }

type ResultSpec struct {
	EventID          string
	CausationID      string
	RecommendationID string
	SourceEventID    string
	RunID            string
	AccountID        string
	StrategyID       string
	Ticker           string
	SequenceNumber   int64
	Status           Status
	StatusReason     string
	AccountSignal    string
	Execution        *Execution
}

type Result struct {
	eventID          string
	causationID      string
	recommendationID string
	sourceEventID    string
	runID            string
	accountID        string
	strategyID       string
	ticker           string
	sequenceNumber   int64
	status           Status
	statusReason     string
	accountSignal    string
	execution        Execution
	hasExecution     bool
}

func NewResult(spec ResultSpec) (Result, error) {
	if err := validateResultSpec(&spec); err != nil {
		return Result{}, err
	}

	result := Result{
		eventID:          spec.EventID,
		causationID:      spec.CausationID,
		recommendationID: spec.RecommendationID,
		sourceEventID:    spec.SourceEventID,
		runID:            spec.RunID,
		accountID:        spec.AccountID,
		strategyID:       spec.StrategyID,
		ticker:           spec.Ticker,
		sequenceNumber:   spec.SequenceNumber,
		status:           spec.Status,
		statusReason:     spec.StatusReason,
		accountSignal:    spec.AccountSignal,
	}

	if spec.Execution != nil {
		result.execution = *spec.Execution
		result.hasExecution = true
	}

	return result, nil
}

func validateResultSpec(spec *ResultSpec) error {
	required := []struct {
		name  string
		value string
	}{
		{"EventID", spec.EventID},
		{"RecommendationID", spec.RecommendationID},
		{"AccountID", spec.AccountID},
		{"StrategyID", spec.StrategyID},
		{"Status", string(spec.Status)},
	}
	for _, field := range required {
		if field.value == "" {
			return fmt.Errorf("recommendationresult: result field %s must not be empty", field.name)
		}
	}

	if spec.SequenceNumber < 0 {
		return errors.New("recommendationresult: result sequenceNumber must not be negative")
	}

	return nil
}

func (r Result) IsFor(identity account.Identity) bool {
	return r.accountID == identity.AccountID() && r.strategyID == identity.StrategyID()
}

func (r Result) Accepted() bool { return r.status == StatusAccepted }

func (r Result) EventID() string { return r.eventID }

func (r Result) CausationID() string { return r.causationID }

func (r Result) RecommendationID() string { return r.recommendationID }

func (r Result) SourceEventID() string { return r.sourceEventID }

func (r Result) RunID() string { return r.runID }

func (r Result) Ticker() string { return r.ticker }

func (r Result) SequenceNumber() int64 { return r.sequenceNumber }

func (r Result) Status() Status { return r.status }

func (r Result) StatusReason() string { return r.statusReason }

func (r Result) AccountSignal() string { return r.accountSignal }

func (r Result) Execution() (Execution, bool) { return r.execution, r.hasExecution }
