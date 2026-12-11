package postgres

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

const (
	AwaitBackoffFloor   = awaitBackoffFloor
	AwaitBackoffCeiling = awaitBackoffCeiling
	ConnectTimeout      = connectTimeout
)

var MigrationsFS = migrationsFS

func Classify(operation string, err error) error {
	return classifyError(operation, err)
}

func ClassifyMigration(operation string, err error) error {
	return classifyMigrationError(operation, err)
}

func MigrationConnConfig(params Params) (*pgx.ConnConfig, error) {
	return newMigrationConnConfig(params)
}

func RedactError(params Params, err error) error {
	return params.redact(err)
}

func NewReadinessWaiterForTest(
	ping func(ctx context.Context) error,
	sleep func(ctx context.Context, d time.Duration) error,
	logger *slog.Logger,
	target string,
) ReadinessWaiterForTest {
	return ReadinessWaiterForTest{readinessWaiter{ping: ping, sleep: sleep, logger: logger, target: target}}
}

type ReadinessWaiterForTest struct {
	waiter readinessWaiter
}

func (w ReadinessWaiterForTest) Await(ctx context.Context) error {
	return w.waiter.await(ctx)
}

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
