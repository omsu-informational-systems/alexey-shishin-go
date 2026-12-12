package registrationevents_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func TestGoldenRegistrationRequest(t *testing.T) {
	t.Parallel()

	description := "golden fixture account"
	req := registrationevents.RegistrationRequestPayload{
		SecretKey:    "golden-secret",
		AccountID:    "acc-golden",
		AccountName:  "Golden Account",
		GroupID:      "group-golden",
		StrategyID:   "strat-golden",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
		Description:  &description,
	}
	fixtures.CheckGolden(t, "registration-request.json", fixtures.MarshalGolden(t, req))
}
