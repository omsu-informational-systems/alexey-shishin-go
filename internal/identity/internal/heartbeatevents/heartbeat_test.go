package heartbeatevents_test

import (
	"encoding/json"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
)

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
