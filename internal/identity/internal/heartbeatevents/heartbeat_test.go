package heartbeatevents_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
)

func TestHeartbeatPayloadRoundTrip(t *testing.T) {
	t.Parallel()

	seq := 7
	original := heartbeatevents.HeartbeatPayload{
		SecretKey:                   "secret",
		AccountID:                   "acc-1",
		GroupID:                     "group-1",
		StrategyID:                  "strategy-1",
		ServiceName:                 "vwap-reversion",
		InstanceID:                  "instance-1",
		Status:                      heartbeatevents.HeartbeatStatusUp,
		StartedAt:                   time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC),
		SentAt:                      time.Date(2026, 10, 17, 10, 5, 0, 0, time.UTC),
		ProcessedCandles:            12,
		PublishedRecommendations:    0,
		LastProcessedSequenceNumber: &seq,
		Metadata:                    map[string]string{"build": "dev"},
	}

	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded heartbeatevents.HeartbeatPayload
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if decoded.AccountID != original.AccountID ||
		decoded.GroupID != original.GroupID ||
		decoded.StrategyID != original.StrategyID ||
		decoded.ServiceName != original.ServiceName ||
		decoded.SecretKey != original.SecretKey ||
		decoded.Status != original.Status ||
		decoded.ProcessedCandles != original.ProcessedCandles ||
		decoded.PublishedRecommendations != original.PublishedRecommendations ||
		!decoded.StartedAt.Equal(original.StartedAt) ||
		!decoded.SentAt.Equal(original.SentAt) {
		t.Fatalf("payload mismatch: got %+v, want %+v", decoded, original)
	}

	if decoded.LastProcessedSequenceNumber == nil || *decoded.LastProcessedSequenceNumber != seq {
		t.Fatalf("expected lastProcessedSequenceNumber %d, got %v", seq, decoded.LastProcessedSequenceNumber)
	}
}

func TestHeartbeatPayloadSerializesMissingSequenceNumberAsNull(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(heartbeatevents.HeartbeatPayload{Status: heartbeatevents.HeartbeatStatusUp})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	value, ok := fields["lastProcessedSequenceNumber"]
	if !ok {
		t.Fatalf("expected lastProcessedSequenceNumber to be present, got %s", raw)
	}

	if string(value) != "null" {
		t.Fatalf("expected lastProcessedSequenceNumber to be null, got %s", value)
	}
}

func TestHeartbeatPayloadSerializesIdentityKeys(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(heartbeatevents.HeartbeatPayload{SecretKey: "s", AccountID: "a", GroupID: "g", StrategyID: "st", ServiceName: "svc"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	for _, key := range []string{"secretKey", "accountId", "groupId", "strategyId", "serviceName"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("expected key %q in %s", key, raw)
		}
	}
}
