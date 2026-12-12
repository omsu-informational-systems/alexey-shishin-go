package heartbeatevents_test

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func TestGoldenHeartbeat(t *testing.T) {
	t.Parallel()

	seq := 42
	hb := heartbeatevents.HeartbeatPayload{
		SecretKey:                   "golden-secret",
		AccountID:                   "acc-golden",
		GroupID:                     "group-golden",
		StrategyID:                  "strat-golden",
		ServiceName:                 "vwap-reversion",
		InstanceID:                  "instance-golden",
		Status:                      heartbeatevents.HeartbeatStatusUp,
		StartedAt:                   time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		SentAt:                      time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		ProcessedCandles:            7,
		PublishedRecommendations:    3,
		LastProcessedSequenceNumber: &seq,
	}
	fixtures.CheckGolden(t, "heartbeat.json", fixtures.MarshalGolden(t, hb))
}
