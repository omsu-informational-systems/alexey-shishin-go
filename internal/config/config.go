package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port           string
	ServiceName    string
	ServiceVersion string

	KafkaBootstrapServers      []string
	KafkaUsername              string
	KafkaPassword              string
	KafkaGroupID               string
	CandleTopic                string
	TopicRegistrationRequest   string
	TopicRegistrationResult    string
	TopicHeartbeat             string
	TopicRecommendationCreated string

	RecommendationMaxCandleAge time.Duration

	AccountSecretKey string
	AccountID        string
	AccountName      string
	GroupID          string
	StrategyID       string
	StrategyName     string
	Description      string

	VWAP     VWAP
	Postgres Postgres
}

type Postgres struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
	SSLMode  string
}

type VWAP struct {
	Window         int
	MinCandles     int
	EntryDeviation float64
	ExitDeviation  float64
	EntryLots      int
	AllowShort     bool
}

const (
	defaultPort           = "8080"
	defaultServiceName    = "vwap-reversion"
	defaultServiceVersion = "0.1.0"

	defaultTopicRegistrationRequest   = "account.registration.request"
	defaultTopicRegistrationResult    = "account.registration.result"
	defaultTopicHeartbeat             = "account.service.heartbeat"
	defaultTopicRecommendationCreated = "strategy.recommendation.created"

	defaultRecommendationMaxCandleAge = 20 * time.Second

	defaultVWAPWindow         = 30
	defaultVWAPMinCandles     = 10
	defaultVWAPEntryDeviation = 0.002
	defaultVWAPExitDeviation  = 0.0005
	defaultVWAPEntryLots      = 1
	defaultVWAPAllowShort     = true

	defaultPostgresHost    = "postgres"
	defaultPostgresPort    = 5432
	defaultPostgresSSLMode = "disable"

	maxPort = 65535
)

func Load() (Config, error) {
	cfg := Config{
		Port:           getEnv("PORT", defaultPort),
		ServiceName:    getEnv("SERVICE_NAME", defaultServiceName),
		ServiceVersion: getEnv("SERVICE_VERSION", defaultServiceVersion),

		TopicRegistrationRequest:   getEnv("TOPIC_REGISTRATION_REQUEST", defaultTopicRegistrationRequest),
		TopicRegistrationResult:    getEnv("TOPIC_REGISTRATION_RESULT", defaultTopicRegistrationResult),
		TopicHeartbeat:             getEnv("TOPIC_HEARTBEAT", defaultTopicHeartbeat),
		TopicRecommendationCreated: getEnv("TOPIC_RECOMMENDATION_CREATED", defaultTopicRecommendationCreated),

		Description: os.Getenv("DESCRIPTION"),
	}

	var err error

	bootstrap, err := requireEnv("KAFKA_BOOTSTRAP_SERVERS")
	if err != nil {
		return Config{}, err
	}

	cfg.KafkaBootstrapServers = splitCSV(bootstrap)
	if len(cfg.KafkaBootstrapServers) == 0 {
		return Config{}, errors.New("config: environment variable KAFKA_BOOTSTRAP_SERVERS has no addresses")
	}

	if cfg.KafkaUsername, err = requireTrimmedEnv("KAFKA_USERNAME"); err != nil {
		return Config{}, err
	}

	if cfg.KafkaPassword, err = requireTrimmedEnv("KAFKA_PASSWORD"); err != nil {
		return Config{}, err
	}

	if cfg.KafkaGroupID, err = requireEnv("KAFKA_GROUP_ID"); err != nil {
		return Config{}, err
	}

	if cfg.CandleTopic, err = requireEnv("CANDLE_TOPIC"); err != nil {
		return Config{}, err
	}

	if cfg.AccountSecretKey, err = requireEnv("ACCOUNT_SECRET_KEY"); err != nil {
		return Config{}, err
	}

	if cfg.AccountID, err = requireEnv("ACCOUNT_ID"); err != nil {
		return Config{}, err
	}

	if cfg.AccountName, err = requireEnv("ACCOUNT_NAME"); err != nil {
		return Config{}, err
	}

	if cfg.GroupID, err = requireEnv("GROUP_ID"); err != nil {
		return Config{}, err
	}

	if cfg.StrategyID, err = requireEnv("STRATEGY_ID"); err != nil {
		return Config{}, err
	}

	if cfg.StrategyName, err = requireEnv("STRATEGY_NAME"); err != nil {
		return Config{}, err
	}

	if cfg.RecommendationMaxCandleAge, err = parseDurationEnv("RECOMMENDATION_MAX_CANDLE_AGE", defaultRecommendationMaxCandleAge); err != nil {
		return Config{}, err
	}

	if cfg.RecommendationMaxCandleAge < 0 {
		return Config{}, fmt.Errorf("config: environment variable RECOMMENDATION_MAX_CANDLE_AGE must not be negative, got %q", os.Getenv("RECOMMENDATION_MAX_CANDLE_AGE"))
	}

	if cfg.VWAP.Window, err = parseIntEnv("VWAP_WINDOW", defaultVWAPWindow); err != nil {
		return Config{}, err
	}

	if cfg.VWAP.MinCandles, err = parseIntEnv("VWAP_MIN_CANDLES", defaultVWAPMinCandles); err != nil {
		return Config{}, err
	}

	if cfg.VWAP.EntryDeviation, err = parseFloatEnv("VWAP_ENTRY_DEVIATION", defaultVWAPEntryDeviation); err != nil {
		return Config{}, err
	}

	if cfg.VWAP.ExitDeviation, err = parseFloatEnv("VWAP_EXIT_DEVIATION", defaultVWAPExitDeviation); err != nil {
		return Config{}, err
	}

	if cfg.VWAP.EntryLots, err = parseIntEnv("VWAP_ENTRY_LOTS", defaultVWAPEntryLots); err != nil {
		return Config{}, err
	}

	if cfg.VWAP.AllowShort, err = parseBoolEnv("VWAP_ALLOW_SHORT", defaultVWAPAllowShort); err != nil {
		return Config{}, err
	}

	if cfg.Postgres, err = loadPostgres(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func loadPostgres() (Postgres, error) {
	var (
		pg  Postgres
		err error
	)

	pg.Host = trimmedEnvOr("POSTGRES_HOST", defaultPostgresHost)
	if pg.Port, err = parseIntEnv("POSTGRES_PORT", defaultPostgresPort); err != nil {
		return Postgres{}, err
	}

	if pg.Port < 1 || pg.Port > maxPort {
		return Postgres{}, fmt.Errorf("config: environment variable POSTGRES_PORT must be between 1 and %d, got %d", maxPort, pg.Port)
	}

	if pg.Database, err = requireTrimmedEnv("POSTGRES_DB"); err != nil {
		return Postgres{}, err
	}

	if pg.User, err = requireTrimmedEnv("POSTGRES_USER"); err != nil {
		return Postgres{}, err
	}

	if pg.Password, err = requireEnv("POSTGRES_PASSWORD"); err != nil {
		return Postgres{}, err
	}

	pg.SSLMode = trimmedEnvOr("POSTGRES_SSLMODE", defaultPostgresSSLMode)

	return pg, nil
}

func requireEnv(name string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return "", fmt.Errorf("config: required environment variable %s is not set", name)
	}

	return v, nil
}

func requireTrimmedEnv(name string) (string, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return "", fmt.Errorf("config: required environment variable %s is not set", name)
	}

	return v, nil
}

func parseDurationEnv(name string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}

	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: environment variable %s must be a valid duration: %w", name, err)
	}

	return d, nil
}

func parseIntEnv(name string, fallback int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: environment variable %s must be a valid integer: %w", name, err)
	}

	return n, nil
}

func parseFloatEnv(name string, fallback float64) (float64, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}

	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("config: environment variable %s must be a valid number: %w", name, err)
	}

	if math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("config: environment variable %s must be a finite number, got %q", name, v)
	}

	return n, nil
}

func parseBoolEnv(name string, fallback bool) (bool, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}

	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("config: environment variable %s must be a valid boolean: %w", name, err)
	}

	return b, nil
}

func trimmedEnvOr(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}

	return fallback
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}

	return fallback
}

func splitCSV(v string) []string {
	parts := strings.Split(v, ",")

	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}

	return out
}
