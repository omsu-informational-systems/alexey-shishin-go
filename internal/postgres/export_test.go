package postgres

import "github.com/omsu-informational-systems/alexey-shishin/internal/ledger"

func EncodeCandleDocumentPayload(record *ledger.CandleRecord) ([]byte, error) {
	return encodeCandlePayload(record)
}

func EncodeRecommendationDocumentEnvelope(record *ledger.RecommendationRecord) ([]byte, error) {
	return encodeRecommendationEnvelope(record)
}

func DecodeRecommendationDocumentEnvelope(payload []byte, record *ledger.RecommendationRecord) error {
	return decodeRecommendationEnvelope(payload, record)
}

type RecommendationDocumentPayload struct {
	SecretKey string `json:"secretKey"`
}

type RecommendationDocument struct {
	Payload RecommendationDocumentPayload `json:"payload"`
}
