package identity

import (
	"context"
	"log/slog"
	"time"

	domain "github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
)

type (
	Identity           = domain.Identity
	IdentitySpec       = domain.IdentitySpec
	RegistrationResult = registration.Result
	RegistrationStatus = registration.Status
)

const (
	StatusRegistered = registration.StatusRegistered
	StatusRejected   = registration.StatusRejected
)

func NewIdentity(spec IdentitySpec) (Identity, error) {
	return domain.NewIdentity(spec)
}

type IDSource interface {
	NewID() string
}

type Runner interface {
	Run(ctx context.Context)
}

type CandleCounters interface {
	ProcessedCandles() int
	LastProcessedSequenceNumber() *int
}

type RecommendationCounter interface {
	PublishedRecommendations() int
}

type HeartbeatCounters struct {
	Candles         CandleCounters
	Recommendations RecommendationCounter
}

type Config struct {
	RegistrationRequestTopic string
	RegistrationResultTopic  string
	HeartbeatTopic           string
	HeartbeatInterval        time.Duration
	AppVersion               string
}

type Deps struct {
	Logger    *slog.Logger
	Opener    broker.ConsumerOpener
	Publisher broker.EnvelopePublisher
	Identity  Identity
	Clock     clock.Clock
	IDs       IDSource
	Fatal     func(message string, err error)
}
