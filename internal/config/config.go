package config

import (
	"fmt"
	"os"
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
		return Config{}, fmt.Errorf("config: environment variable KAFKA_BOOTSTRAP_SERVERS has no addresses")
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

	return cfg, nil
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
