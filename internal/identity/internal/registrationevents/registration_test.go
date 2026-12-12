package registrationevents_test

import (
	"encoding/json"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
)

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
