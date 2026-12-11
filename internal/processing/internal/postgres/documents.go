package postgres

import (
	"encoding/json"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

type candleInstrumentDocument struct {
	Ticker   string `json:"ticker"`
	FIGI     string `json:"figi"`
	Currency string `json:"currency"`
	LotSize  int    `json:"lotSize"`
}

type candleDocument struct {
	RunID          string                   `json:"runId"`
	GroupID        string                   `json:"groupId"`
	Instrument     candleInstrumentDocument `json:"instrument"`
	Timeframe      string                   `json:"timeframe"`
	SequenceNumber int64                    `json:"sequenceNumber"`
	CandleTime     time.Time                `json:"candleTime"`
	TradingDate    string                   `json:"tradingDate"`
	SessionPhase   string                   `json:"sessionPhase"`
	Open           string                   `json:"open"`
	High           string                   `json:"high"`
	Low            string                   `json:"low"`
	Close          string                   `json:"close"`
	Volume         int64                    `json:"volume"`
	IsWarmup       bool                     `json:"isWarmup"`
}

func candleDocumentOf(record *ledger.CandleRecord) candleDocument {
	return candleDocument{
		RunID:   record.RunID,
		GroupID: record.GroupID,
		Instrument: candleInstrumentDocument{
			Ticker:   record.Ticker,
			FIGI:     record.FIGI,
			Currency: record.Currency,
			LotSize:  record.LotSize,
		},
		Timeframe:      record.Timeframe,
		SequenceNumber: record.SequenceNumber,
		CandleTime:     record.CandleTime,
		TradingDate:    record.TradingDate,
		SessionPhase:   record.SessionPhase,
		Open:           record.Open,
		High:           record.High,
		Low:            record.Low,
		Close:          record.Close,
		Volume:         record.Volume,
		IsWarmup:       record.IsWarmup,
	}
}

func encodeCandlePayload(record *ledger.CandleRecord) ([]byte, error) {
	return json.Marshal(candleDocumentOf(record))
}

type recommendationPayloadDocument struct {
	RecommendationID  string         `json:"recommendationId"`
	SourceEventID     string         `json:"sourceEventId"`
	RunID             string         `json:"runId"`
	SequenceNumber    int64          `json:"sequenceNumber"`
	Instrument        string         `json:"instrument"`
	SecretKey         string         `json:"secretKey"`
	StrategyID        string         `json:"strategyId"`
	AccountID         string         `json:"accountId"`
	GroupID           string         `json:"groupId"`
	Signal            string         `json:"signal"`
	Confidence        float64        `json:"confidence"`
	SuggestedQuantity int            `json:"suggestedQuantity"`
	DataQuality       string         `json:"dataQuality"`
	Reason            string         `json:"reason"`
	ProcessingTimeMs  int64          `json:"processingTimeMs"`
	Metadata          map[string]any `json:"metadata"`
}

type recommendationDocument struct {
	EventID       string                        `json:"eventId"`
	EventType     string                        `json:"eventType"`
	SchemaVersion string                        `json:"schemaVersion"`
	OccurredAt    time.Time                     `json:"occurredAt"`
	CorrelationID string                        `json:"correlationId"`
	CausationID   *string                       `json:"causationId"`
	Producer      string                        `json:"producer"`
	Payload       recommendationPayloadDocument `json:"payload"`
}

const (
	recommendationCreatedEventType = "strategy.recommendation.created"
	recommendationSchemaVersion    = "1.0"
)

func recommendationDocumentOf(record *ledger.RecommendationRecord) recommendationDocument {
	causationID := record.CausationID

	return recommendationDocument{
		EventID:       record.EventID,
		EventType:     recommendationCreatedEventType,
		SchemaVersion: recommendationSchemaVersion,
		OccurredAt:    record.OccurredAt,
		CorrelationID: record.CorrelationID,
		CausationID:   &causationID,
		Producer:      record.Producer,
		Payload: recommendationPayloadDocument{
			RecommendationID:  record.RecommendationID,
			SourceEventID:     record.SourceEventID,
			RunID:             record.RunID,
			SequenceNumber:    record.SequenceNumber,
			Instrument:        record.Ticker,
			SecretKey:         "",
			StrategyID:        record.StrategyID,
			AccountID:         record.AccountID,
			GroupID:           record.GroupID,
			Signal:            record.Signal,
			Confidence:        record.Confidence,
			SuggestedQuantity: record.SuggestedQuantity,
			DataQuality:       record.DataQuality,
			Reason:            record.Reason,
			ProcessingTimeMs:  record.ProcessingTime.Milliseconds(),
			Metadata:          metadataOrEmptyDocument(record.Metadata),
		},
	}
}

func metadataOrEmptyDocument(metadata map[string]any) map[string]any {
	if metadata == nil {
		return map[string]any{}
	}

	return metadata
}

func encodeRecommendationEnvelope(record *ledger.RecommendationRecord) ([]byte, error) {
	return json.Marshal(recommendationDocumentOf(record))
}

func decodeRecommendationEnvelope(payload []byte, record *ledger.RecommendationRecord) error {
	var document recommendationDocument
	if err := json.Unmarshal(payload, &document); err != nil {
		return err
	}

	record.EventID = document.EventID
	record.OccurredAt = document.OccurredAt

	record.CorrelationID = document.CorrelationID
	if document.CausationID != nil {
		record.CausationID = *document.CausationID
	}

	record.Producer = document.Producer
	record.RecommendationID = document.Payload.RecommendationID
	record.SourceEventID = document.Payload.SourceEventID
	record.RunID = document.Payload.RunID
	record.SequenceNumber = document.Payload.SequenceNumber
	record.Ticker = document.Payload.Instrument
	record.StrategyID = document.Payload.StrategyID
	record.AccountID = document.Payload.AccountID
	record.GroupID = document.Payload.GroupID
	record.Signal = document.Payload.Signal
	record.Confidence = document.Payload.Confidence
	record.SuggestedQuantity = document.Payload.SuggestedQuantity
	record.DataQuality = document.Payload.DataQuality
	record.Reason = document.Payload.Reason
	record.ProcessingTime = time.Duration(document.Payload.ProcessingTimeMs) * time.Millisecond
	record.Metadata = document.Payload.Metadata

	return nil
}
