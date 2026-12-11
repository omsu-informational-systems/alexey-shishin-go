package app

import (
	"context"
	"log/slog"
	"sync"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
)

type registrar interface {
	Run(ctx context.Context) (identity.RegistrationResult, error)
}

type Runner interface {
	Run(ctx context.Context)
}

type RegistrarFunc func(ctx context.Context) (identity.RegistrationResult, error)

func (f RegistrarFunc) Run(ctx context.Context) (identity.RegistrationResult, error) { return f(ctx) }

type RunnerFunc func(ctx context.Context)

func (f RunnerFunc) Run(ctx context.Context) { f(ctx) }

type Service struct {
	Registrar    registrar
	OnRegistered []Runner
	Logger       *slog.Logger
}

func (s *Service) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}

	return slog.Default()
}

func (s *Service) Run(ctx context.Context) {
	result, err := s.Registrar.Run(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.log().Error("registration flow failed", "error", err.Error())
		}

		return
	}

	if result.Status != identity.StatusRegistered {
		s.log().Error("registration rejected by platform", "reason", result.Reason)

		return
	}

	var wg sync.WaitGroup
	for _, r := range s.OnRegistered {
		wg.Add(1)
		go func() {
			defer wg.Done()

			r.Run(ctx)
		}()
	}

	wg.Wait()
}
