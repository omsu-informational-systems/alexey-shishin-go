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
	TopicRecommendationResult  string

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

type lookupFunc func(string) (string, bool)

const (
	defaultPort           = "8080"
	defaultServiceName    = "vwap-reversion"
	defaultServiceVersion = "0.1.0"

	defaultTopicRegistrationRequest   = "account.registration.request"
	defaultTopicRegistrationResult    = "account.registration.result"
	defaultTopicHeartbeat             = "account.service.heartbeat"
	defaultTopicRecommendationCreated = "strategy.recommendation.created"
	defaultTopicRecommendationResult  = "strategy.recommendation.result"

	defaultRecommendationMaxCandleAge = 50 * time.Second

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
	return loadConfig(os.LookupEnv)
}

func loadConfig(lookup lookupFunc) (Config, error) {
	version, err := loadServiceVersion(lookup)
	if err != nil {
		return Config{}, err
	}

	cfg := loadOptionalFields(lookup)
	cfg.ServiceVersion = version

	if cfg.KafkaBootstrapServers, err = loadBootstrapServers(lookup); err != nil {
		return Config{}, err
	}

	required, err := loadRequiredFields(lookup)
	if err != nil {
		return Config{}, err
	}

	applyRequiredFields(&cfg, required)

	if cfg.RecommendationMaxCandleAge, err = loadRecommendationMaxCandleAge(lookup); err != nil {
		return Config{}, err
	}

	if cfg.VWAP, err = loadVWAP(lookup); err != nil {
		return Config{}, err
	}

	if cfg.Postgres, err = loadPostgres(lookup); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func loadOptionalFields(lookup lookupFunc) Config {
	return Config{
		Port:        getEnv(lookup, "PORT", defaultPort),
		ServiceName: getEnv(lookup, "SERVICE_NAME", defaultServiceName),

		TopicRegistrationRequest:   getEnv(lookup, "TOPIC_REGISTRATION_REQUEST", defaultTopicRegistrationRequest),
		TopicRegistrationResult:    getEnv(lookup, "TOPIC_REGISTRATION_RESULT", defaultTopicRegistrationResult),
		TopicHeartbeat:             getEnv(lookup, "TOPIC_HEARTBEAT", defaultTopicHeartbeat),
		TopicRecommendationCreated: getEnv(lookup, "TOPIC_RECOMMENDATION_CREATED", defaultTopicRecommendationCreated),
		TopicRecommendationResult:  getEnv(lookup, "TOPIC_RECOMMENDATION_RESULT", defaultTopicRecommendationResult),

		Description: getEnv(lookup, "DESCRIPTION", ""),
	}
}

func applyRequiredFields(cfg *Config, required requiredFields) {
	cfg.KafkaUsername = required.kafkaUsername
	cfg.KafkaPassword = required.kafkaPassword
	cfg.KafkaGroupID = required.kafkaGroupID
	cfg.CandleTopic = required.candleTopic
	cfg.AccountSecretKey = required.accountSecretKey
	cfg.AccountID = required.accountID
	cfg.AccountName = required.accountName
	cfg.GroupID = required.groupID
	cfg.StrategyID = required.strategyID
	cfg.StrategyName = required.strategyName
}

func loadBootstrapServers(lookup lookupFunc) ([]string, error) {
	bootstrap, err := requireEnv(lookup, "KAFKA_BOOTSTRAP_SERVERS")
	if err != nil {
		return nil, err
	}

	servers := splitCSV(bootstrap)
	if len(servers) == 0 {
		return nil, errors.New("config: environment variable KAFKA_BOOTSTRAP_SERVERS has no addresses")
	}

	return servers, nil
}

func loadRecommendationMaxCandleAge(lookup lookupFunc) (time.Duration, error) {
	age, err := parseDurationEnv(lookup, "RECOMMENDATION_MAX_CANDLE_AGE", defaultRecommendationMaxCandleAge)
	if err != nil {
		return 0, err
	}

	if age < 0 {
		v, _ := lookup("RECOMMENDATION_MAX_CANDLE_AGE")

		return 0, fmt.Errorf(
			"config: environment variable RECOMMENDATION_MAX_CANDLE_AGE must not be negative, got %q", v,
		)
	}

	return age, nil
}

type requiredFields struct {
	kafkaUsername    string
	kafkaPassword    string
	kafkaGroupID     string
	candleTopic      string
	accountSecretKey string
	accountID        string
	accountName      string
	groupID          string
	strategyID       string
	strategyName     string
}

func loadRequiredFields(lookup lookupFunc) (requiredFields, error) {
	var fields requiredFields

	kafka, err := loadKafkaRequiredFields(lookup)
	if err != nil {
		return requiredFields{}, err
	}

	fields.kafkaUsername = kafka.kafkaUsername
	fields.kafkaPassword = kafka.kafkaPassword
	fields.kafkaGroupID = kafka.kafkaGroupID
	fields.candleTopic = kafka.candleTopic

	account, err := loadAccountRequiredFields(lookup)
	if err != nil {
		return requiredFields{}, err
	}

	fields.accountSecretKey = account.accountSecretKey
	fields.accountID = account.accountID
	fields.accountName = account.accountName
	fields.groupID = account.groupID
	fields.strategyID = account.strategyID
	fields.strategyName = account.strategyName

	return fields, nil
}

type kafkaRequiredFields struct {
	kafkaUsername string
	kafkaPassword string
	kafkaGroupID  string
	candleTopic   string
}

func loadKafkaRequiredFields(lookup lookupFunc) (kafkaRequiredFields, error) {
	var (
		fields kafkaRequiredFields
		err    error
	)

	if fields.kafkaUsername, err = requireTrimmedEnv(lookup, "KAFKA_USERNAME"); err != nil {
		return kafkaRequiredFields{}, err
	}

	if fields.kafkaPassword, err = requireTrimmedEnv(lookup, "KAFKA_PASSWORD"); err != nil {
		return kafkaRequiredFields{}, err
	}

	if fields.kafkaGroupID, err = requireEnv(lookup, "KAFKA_GROUP_ID"); err != nil {
		return kafkaRequiredFields{}, err
	}

	if fields.candleTopic, err = requireEnv(lookup, "CANDLE_TOPIC"); err != nil {
		return kafkaRequiredFields{}, err
	}

	return fields, nil
}

type accountRequiredFields struct {
	accountSecretKey string
	accountID        string
	accountName      string
	groupID          string
	strategyID       string
	strategyName     string
}

func loadAccountRequiredFields(lookup lookupFunc) (accountRequiredFields, error) {
	var (
		fields accountRequiredFields
		err    error
	)

	if fields.accountSecretKey, err = requireEnv(lookup, "ACCOUNT_SECRET_KEY"); err != nil {
		return accountRequiredFields{}, err
	}

	if fields.accountID, err = requireEnv(lookup, "ACCOUNT_ID"); err != nil {
		return accountRequiredFields{}, err
	}

	if fields.accountName, err = requireEnv(lookup, "ACCOUNT_NAME"); err != nil {
		return accountRequiredFields{}, err
	}

	if fields.groupID, err = requireEnv(lookup, "GROUP_ID"); err != nil {
		return accountRequiredFields{}, err
	}

	if fields.strategyID, err = requireEnv(lookup, "STRATEGY_ID"); err != nil {
		return accountRequiredFields{}, err
	}

	if fields.strategyName, err = requireEnv(lookup, "STRATEGY_NAME"); err != nil {
		return accountRequiredFields{}, err
	}

	return fields, nil
}

func loadVWAP(lookup lookupFunc) (VWAP, error) {
	var (
		vwap VWAP
		err  error
	)

	if vwap.Window, err = parseIntEnv(lookup, "VWAP_WINDOW", defaultVWAPWindow); err != nil {
		return VWAP{}, err
	}

	if vwap.MinCandles, err = parseIntEnv(lookup, "VWAP_MIN_CANDLES", defaultVWAPMinCandles); err != nil {
		return VWAP{}, err
	}

	if vwap.EntryDeviation, err = parseFloatEnv(lookup, "VWAP_ENTRY_DEVIATION", defaultVWAPEntryDeviation); err != nil {
		return VWAP{}, err
	}

	if vwap.ExitDeviation, err = parseFloatEnv(lookup, "VWAP_EXIT_DEVIATION", defaultVWAPExitDeviation); err != nil {
		return VWAP{}, err
	}

	if vwap.EntryLots, err = parseIntEnv(lookup, "VWAP_ENTRY_LOTS", defaultVWAPEntryLots); err != nil {
		return VWAP{}, err
	}

	if vwap.AllowShort, err = parseBoolEnv(lookup, "VWAP_ALLOW_SHORT", defaultVWAPAllowShort); err != nil {
		return VWAP{}, err
	}

	return vwap, nil
}

func loadPostgres(lookup lookupFunc) (Postgres, error) {
	var (
		pg  Postgres
		err error
	)

	pg.Host = trimmedEnvOr(lookup, "POSTGRES_HOST", defaultPostgresHost)
	if pg.Port, err = parseIntEnv(lookup, "POSTGRES_PORT", defaultPostgresPort); err != nil {
		return Postgres{}, err
	}

	if pg.Port < 1 || pg.Port > maxPort {
		return Postgres{}, fmt.Errorf(
			"config: environment variable POSTGRES_PORT must be between 1 and %d, got %d", maxPort, pg.Port,
		)
	}

	if pg.Database, err = requireTrimmedEnv(lookup, "POSTGRES_DB"); err != nil {
		return Postgres{}, err
	}

	if pg.User, err = requireTrimmedEnv(lookup, "POSTGRES_USER"); err != nil {
		return Postgres{}, err
	}

	if pg.Password, err = requireEnv(lookup, "POSTGRES_PASSWORD"); err != nil {
		return Postgres{}, err
	}

	pg.SSLMode = trimmedEnvOr(lookup, "POSTGRES_SSLMODE", defaultPostgresSSLMode)

	return pg, nil
}

func requireEnv(lookup lookupFunc, name string) (string, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
		return "", fmt.Errorf("config: required environment variable %s is not set", name)
	}

	return v, nil
}

func requireTrimmedEnv(lookup lookupFunc, name string) (string, error) {
	v, _ := lookup(name)

	v = strings.TrimSpace(v)
	if v == "" {
		return "", fmt.Errorf("config: required environment variable %s is not set", name)
	}

	return v, nil
}

func parseDurationEnv(lookup lookupFunc, name string, fallback time.Duration) (time.Duration, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
		return fallback, nil
	}

	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: environment variable %s must be a valid duration: %w", name, err)
	}

	return d, nil
}

func parseIntEnv(lookup lookupFunc, name string, fallback int) (int, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
		return fallback, nil
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: environment variable %s must be a valid integer: %w", name, err)
	}

	return n, nil
}

func parseFloatEnv(lookup lookupFunc, name string, fallback float64) (float64, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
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

func parseBoolEnv(lookup lookupFunc, name string, fallback bool) (bool, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
		return fallback, nil
	}

	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("config: environment variable %s must be a valid boolean: %w", name, err)
	}

	return b, nil
}

func trimmedEnvOr(lookup lookupFunc, name, fallback string) string {
	v, _ := lookup(name)
	if v = strings.TrimSpace(v); v != "" {
		return v
	}

	return fallback
}

func getEnv(lookup lookupFunc, key, fallback string) string {
	if v, ok := lookup(key); ok && v != "" {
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
