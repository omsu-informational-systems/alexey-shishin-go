package identity

import (
	"context"
	"errors"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeat"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const (
	registrationGroupSuffix  = "registration"
	registrationReaderHealth = "registration-reader"
	appVersionKey            = "appVersion"
)

type Module struct {
	cfg                Config
	deps               Deps
	envelopes          events.EnvelopeFactory
	registrationHealth *registration.HealthChecker
	readerLiveness     *broker.LivenessChecker
}

func New(cfg Config, deps Deps) *Module {
	return &Module{
		cfg:                cfg,
		deps:               deps,
		envelopes:          events.EnvelopeFactory{Clock: deps.Clock, IDs: deps.IDs},
		registrationHealth: registration.NewHealthChecker(),
		readerLiveness:     broker.NewLivenessChecker(registrationReaderHealth),
	}
}

func (m *Module) RegistrationHealth() health.Checker {
	return m.registrationHealth
}

func (m *Module) RegistrationReaderHealth() health.Checker {
	return m.readerLiveness
}

func (m *Module) HealthCheckers() []health.Checker {
	return []health.Checker{m.RegistrationHealth(), m.RegistrationReaderHealth()}
}

func (m *Module) Register(ctx context.Context, account Identity) (RegistrationResult, error) {
	reader, err := m.deps.Opener.OpenConsumer(ctx, broker.ConsumerSpec{
		Topic:       m.cfg.RegistrationResultTopic,
		GroupSuffix: registrationGroupSuffix,
		StartOffset: broker.FirstOffset,
		Liveness:    m.readerLiveness,
	})
	if errors.Is(err, broker.ErrClosed) {
		return RegistrationResult{}, context.Canceled
	}

	if err != nil {
		if ctx.Err() == nil {
			m.deps.Fatal("registration result reader setup failed", err)
		}

		return RegistrationResult{}, err
	}

	defer func() { _ = reader.Close() }()

	return m.runFlow(ctx, reader, account)
}

func (m *Module) runFlow(ctx context.Context, reader broker.Consumer, account Identity) (RegistrationResult, error) {
	publisher, err := messaging.NewRegistrationPublisher(m.deps.Publisher, m.envelopes)
	if err != nil {
		m.deps.Fatal("registration publisher setup failed", err)

		return RegistrationResult{}, err
	}

	source, err := messaging.NewRegistrationSource(reader, m.deps.Logger)
	if err != nil {
		m.deps.Fatal("registration source setup failed", err)

		return RegistrationResult{}, err
	}

	flow := &registration.Flow{
		Producer:     publisher,
		Consumer:     source,
		Identity:     account,
		RequestTopic: m.cfg.RegistrationRequestTopic,
		ResultTopic:  m.cfg.RegistrationResultTopic,
		Health:       m.registrationHealth,
		Logger:       m.deps.Logger,
		Clock:        m.deps.Clock,
		IDs:          m.deps.IDs,
	}

	return flow.Run(ctx)
}

func (m *Module) Heartbeat(account Identity, counters HeartbeatCounters) Runner {
	return &heartbeat.Heartbeat{
		Producer:        m.deps.Publisher,
		Topic:           m.cfg.HeartbeatTopic,
		Interval:        m.cfg.HeartbeatInterval,
		Identity:        account,
		InstanceID:      m.deps.IDs.NewID(),
		StartedAt:       m.deps.Clock.Now().UTC(),
		Candles:         counters.Candles,
		Recommendations: counters.Recommendations,
		Metadata:        map[string]string{appVersionKey: m.cfg.AppVersion},
		Logger:          m.deps.Logger,
		Clock:           m.deps.Clock,
		Envelopes:       m.envelopes,
		IDs:             m.deps.IDs,
	}
}
