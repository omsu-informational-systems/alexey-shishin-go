package recommendationevents

const EventTypeRecommendationResult = "strategy.recommendation.result"

type RecommendationResultPayload struct {
	RecommendationID     string            `json:"recommendationId"`
	DecisionID           string            `json:"decisionId"`
	SourceEventID        string            `json:"sourceEventId"`
	RunID                string            `json:"runId"`
	StrategyID           string            `json:"strategyId"`
	AccountID            string            `json:"accountId"`
	PortfolioID          string            `json:"portfolioId"`
	GroupID              string            `json:"groupId"`
	Instrument           string            `json:"instrument"`
	SequenceNumber       int64             `json:"sequenceNumber"`
	RecommendationStatus string            `json:"recommendationStatus"`
	StatusReason         string            `json:"statusReason"`
	AccountSignal        string            `json:"accountSignal"`
	AccountExecution     *AccountExecution `json:"accountExecution,omitempty"`
	AccountPortfolio     *AccountPortfolio `json:"accountPortfolio,omitempty"`
	GroupDecision        *GroupDecision    `json:"groupDecision,omitempty"`
}

type AccountExecution struct {
	ExecutionID string `json:"executionId"`
	Side        string `json:"side"`
	Quantity    int64  `json:"quantity"`
	Price       string `json:"price"`
	Commission  string `json:"commission"`
	Status      string `json:"status"`
	Reason      string `json:"reason"`
}

type AccountPortfolio struct {
	Cash             string `json:"cash"`
	PositionQuantity int64  `json:"positionQuantity"`
	AveragePrice     string `json:"averagePrice"`
	TotalValue       string `json:"totalValue"`
	RealizedPnl      string `json:"realizedPnl"`
	UnrealizedPnl    string `json:"unrealizedPnl"`
}

type GroupDecision struct {
	Decision                string `json:"decision"`
	Quantity                int64  `json:"quantity"`
	AcceptedRecommendations int64  `json:"acceptedRecommendations"`
	ReceivedRecommendations int64  `json:"receivedRecommendations"`
}
