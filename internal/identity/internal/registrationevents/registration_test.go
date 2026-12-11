package registrationevents_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
)

func TestRegistrationRequestPayloadRoundTrip(t *testing.T) {
	t.Parallel()

	description := "учебный стенд"
	original := registrationevents.RegistrationRequestPayload{
		SecretKey:    "secret",
		AccountID:    "acc-1",
		AccountName:  "vwap-account",
		GroupID:      "group-1",
		StrategyID:   "strategy-1",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
		Description:  &description,
	}

	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded registrationevents.RegistrationRequestPayload
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if !reflect.DeepEqual(decoded, original) {
		t.Fatalf("payload mismatch: got %+v, want %+v", decoded, original)
	}
}

func TestRegistrationResultPayloadRoundTrip(t *testing.T) {
	t.Parallel()

	original := registrationevents.RegistrationResultPayload{
		SecretKey:   "secret",
		AccountID:   "acc-1",
		GroupID:     "group-1",
		StrategyID:  "strategy-1",
		ServiceName: "vwap-reversion",
		Status:      registrationevents.RegistrationStatusRejected,
		Reason:      "duplicate accountId",
	}

	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded registrationevents.RegistrationResultPayload
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if decoded != original {
		t.Fatalf("payload mismatch: got %+v, want %+v", decoded, original)
	}
}

func TestRegistrationResultPayloadSerializesAccountIDForMatching(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(registrationevents.RegistrationResultPayload{AccountID: "acc-1", Status: registrationevents.RegistrationStatusRegistered})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if string(fields["accountId"]) != `"acc-1"` {
		t.Fatalf("expected accountId in %s", raw)
	}
}

func TestRegistrationRequestPayloadSerializesRequiredKeys(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(registrationevents.RegistrationRequestPayload{
		SecretKey: "s", AccountID: "a", GroupID: "g", StrategyID: "st", ServiceName: "svc",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	for _, key := range []string{"accountId", "groupId", "strategyId", "serviceName", "secretKey"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("expected key %q in %s", key, raw)
		}
	}
}
