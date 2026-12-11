package processing

import (
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
)

type PostgresSettings struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
	SSLMode  string
}

type VWAPSettings struct {
	Window         int
	MinCandles     int
	EntryDeviation float64
	ExitDeviation  float64
	EntryLots      int
	AllowShort     bool
}

type Config struct {
	Postgres            PostgresSettings
	VWAP                VWAPSettings
	RecommendationTopic string
	ResultTopic         string
	MaxCandleAge        time.Duration
}

type Deps struct {
	Logger    *slog.Logger
	Opener    broker.ConsumerOpener
	Publisher broker.EnvelopePublisher
	Identity  identity.Identity
	Sequence  market.CandleStats
	Clock     clock.Clock
	Fatal     func(message string, err error)
}
