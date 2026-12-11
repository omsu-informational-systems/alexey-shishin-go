package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type rawResultReader interface {
	Fetch(ctx context.Context) (broker.Message, error)
	Commit(ctx context.Context, msg broker.Message) error
	Prime(ctx context.Context) (broker.Message, bool)
	Ready() bool
}

type RegistrationSource struct {
	Consumer rawResultReader
	Logger   *slog.Logger
}

func NewRegistrationSource(consumer rawResultReader, logger *slog.Logger) (*RegistrationSource, error) {
	if consumer == nil {
		return nil, errors.New("messaging: registration source requires a consumer")
	}

	return &RegistrationSource{Consumer: consumer, Logger: logger}, nil
}

func (s *RegistrationSource) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}

	return slog.Default()
}

func (s *RegistrationSource) Ready() bool {
	return s.Consumer.Ready()
}

func (*RegistrationSource) Commit(ctx context.Context, reply registration.Reply) error {
	return reply.Commit(ctx)
}

func (s *RegistrationSource) Fetch(ctx context.Context) (registration.Reply, error) {
	for {
		msg, err := s.Consumer.Fetch(ctx)
		if err != nil {
			return registration.Reply{}, err
		}

		reply, ok := s.decode(&msg)
		if !ok {
			continue
		}

		return reply, nil
	}
}

func (s *RegistrationSource) Prime(ctx context.Context) (registration.Reply, bool) {
	msg, ok := s.Consumer.Prime(ctx)
	if !ok {
		return registration.Reply{}, false
	}

	reply, ok := s.decode(&msg)
	if !ok {
		return registration.Reply{}, false
	}

	return reply, true
}

func (s *RegistrationSource) decode(msg *broker.Message) (registration.Reply, bool) {
	var envelope events.Envelope
	if err := json.Unmarshal(msg.Value, &envelope); err != nil {
		s.log().Warn("registration result envelope decode failed, skipping", "error", err.Error())

		return registration.Reply{}, false
	}

	if envelope.EventType != registration.EventTypeRegistrationResult {
		return registration.Reply{}, false
	}

	var payload registrationevents.RegistrationResultPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		s.log().Warn("registration result payload decode failed, skipping", "error", err.Error())

		return registration.Reply{}, false
	}

	causationID := ""
	if envelope.CausationID != nil {
		causationID = *envelope.CausationID
	}

	reply := registration.NewReply(
		payload.AccountID,
		causationID,
		registration.Status(payload.Status),
		payload.Reason,
		func(ctx context.Context) error { return s.Consumer.Commit(ctx, *msg) },
	)

	return reply, true
}
