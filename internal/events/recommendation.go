package events

const EventTypeRecommendationCreated = "strategy.recommendation.created"

const (
	SignalHold = "HOLD"

	DataQualityOK       = "OK"
	DataQualityDegraded = "DEGRADED"
)

type RecommendationCreatedPayload struct {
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
