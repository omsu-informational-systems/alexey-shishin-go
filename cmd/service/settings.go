package main

import (
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing"
)

func setupIdentity(cfg config.Config, logger *slog.Logger) identity.Identity {
	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    cfg.AccountSecretKey,
		AccountID:    cfg.AccountID,
		AccountName:  cfg.AccountName,
		GroupID:      cfg.GroupID,
		StrategyID:   cfg.StrategyID,
		StrategyName: cfg.StrategyName,
		ServiceName:  cfg.ServiceName,
		Description:  cfg.Description,
	})
	if err != nil {
		fatal(logger, "account identity setup failed", err)
	}

	return registered
}

func identityConfig(cfg config.Config) identity.Config {
	return identity.Config{
		RegistrationRequestTopic: cfg.TopicRegistrationRequest,
		RegistrationResultTopic:  cfg.TopicRegistrationResult,
		HeartbeatTopic:           cfg.TopicHeartbeat,
		AppVersion:               cfg.ServiceVersion,
	}
}

func processingConfig(cfg config.Config) processing.Config {
	return processing.Config{
		Postgres: processing.PostgresSettings{
			Host:     cfg.Postgres.Host,
			Port:     cfg.Postgres.Port,
			Database: cfg.Postgres.Database,
			User:     cfg.Postgres.User,
			Password: cfg.Postgres.Password,
			SSLMode:  cfg.Postgres.SSLMode,
		},
		VWAP: processing.VWAPSettings{
			Window:         cfg.VWAP.Window,
			MinCandles:     cfg.VWAP.MinCandles,
			EntryDeviation: cfg.VWAP.EntryDeviation,
			ExitDeviation:  cfg.VWAP.ExitDeviation,
			EntryLots:      cfg.VWAP.EntryLots,
			AllowShort:     cfg.VWAP.AllowShort,
		},
		RecommendationTopic: cfg.TopicRecommendationCreated,
		ResultTopic:         cfg.TopicRecommendationResult,
		MaxCandleAge:        cfg.RecommendationMaxCandleAge,
	}
}
