package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
)

func requiredEnv() map[string]string {
	return map[string]string{
		"KAFKA_BOOTSTRAP_SERVERS": "broker1:9094,broker2:9094",
		"KAFKA_USERNAME":          "student",
		"KAFKA_PASSWORD":          "pwd",
		"KAFKA_GROUP_ID":          "group-vwap-reversion",
		"CANDLE_TOPIC":            "market.candle.closed",
		"ACCOUNT_SECRET_KEY":      "secret",
		"ACCOUNT_ID":              "acc-1",
		"ACCOUNT_NAME":            "vwap-account",
		"GROUP_ID":                "teaching-group-1",
		"STRATEGY_ID":             "strategy-1",
		"STRATEGY_NAME":           "vwap-reversion",
		"POSTGRES_DB":             "vwap",
		"POSTGRES_USER":           "vwap_user",
		"POSTGRES_PASSWORD":       "pg-secret",
	}
}

func lookupOf(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := env[name]

		return v, ok
	}
}

func TestLoadSucceedsWithAllRequiredVarsSet(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(cfg.KafkaBootstrapServers) != 2 || cfg.KafkaBootstrapServers[0] != "broker1:9094" || cfg.KafkaBootstrapServers[1] != "broker2:9094" {
		t.Fatalf("unexpected KafkaBootstrapServers: %v", cfg.KafkaBootstrapServers)
	}

	if cfg.TopicRegistrationRequest != "account.registration.request" {
		t.Fatalf("expected default registration request topic, got %q", cfg.TopicRegistrationRequest)
	}

	if cfg.TopicRegistrationResult != "account.registration.result" {
		t.Fatalf("expected default registration result topic, got %q", cfg.TopicRegistrationResult)
	}

	if cfg.TopicHeartbeat != "account.service.heartbeat" {
		t.Fatalf("expected default heartbeat topic, got %q", cfg.TopicHeartbeat)
	}

	if cfg.TopicRecommendationCreated != "strategy.recommendation.created" {
		t.Fatalf("expected default recommendation created topic, got %q", cfg.TopicRecommendationCreated)
	}
}

func TestLoadAllowsOverridingRecommendationCreatedTopic(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["TOPIC_RECOMMENDATION_CREATED"] = "custom.recommendation.created"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.TopicRecommendationCreated != "custom.recommendation.created" {
		t.Fatalf("expected overridden topic, got %q", cfg.TopicRecommendationCreated)
	}
}

func TestLoadDefaultsRecommendationResultTopic(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.TopicRecommendationResult != "strategy.recommendation.result" {
		t.Fatalf("expected default recommendation result topic, got %q", cfg.TopicRecommendationResult)
	}
}

func TestLoadAllowsOverridingRecommendationResultTopic(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["TOPIC_RECOMMENDATION_RESULT"] = "custom.recommendation.result"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.TopicRecommendationResult != "custom.recommendation.result" {
		t.Fatalf("expected overridden topic, got %q", cfg.TopicRecommendationResult)
	}
}

func TestLoadEachRequiredVarMissingNamesItInError(t *testing.T) {
	t.Parallel()

	requiredVars := []string{
		"KAFKA_BOOTSTRAP_SERVERS",
		"KAFKA_USERNAME",
		"KAFKA_PASSWORD",
		"KAFKA_GROUP_ID",
		"CANDLE_TOPIC",
		"ACCOUNT_SECRET_KEY",
		"ACCOUNT_ID",
		"ACCOUNT_NAME",
		"GROUP_ID",
		"STRATEGY_ID",
		"STRATEGY_NAME",
		"POSTGRES_DB",
		"POSTGRES_USER",
		"POSTGRES_PASSWORD",
	}

	for _, missing := range requiredVars {
		t.Run(missing, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env[missing] = ""

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error when %s is missing, got nil", missing)
			}

			if !strings.Contains(err.Error(), missing) {
				t.Fatalf("expected error to name the missing variable %s, got %q", missing, err.Error())
			}
		})
	}
}

func TestLoadDoesNotExitProcessOnMissingVar(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFrom(lookupOf(map[string]string{}))
	if err == nil {
		t.Fatalf("expected an error, got nil")
	}
}

func TestLoadDefaultsForOptionalFields(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Port != "8080" {
		t.Fatalf("expected default port %q, got %q", "8080", cfg.Port)
	}

	if cfg.ServiceName != "vwap-reversion" {
		t.Fatalf("expected default service name %q, got %q", "vwap-reversion", cfg.ServiceName)
	}

	if cfg.Description != "" {
		t.Fatalf("expected empty description by default, got %q", cfg.Description)
	}
}

func TestLoadTrimsSurroundingWhitespaceOfKafkaCredentials(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["KAFKA_USERNAME"] = "  student\n"
	env["KAFKA_PASSWORD"] = "\tpwd \r\n"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.KafkaUsername != "student" {
		t.Fatalf("expected trimmed username, got %q", cfg.KafkaUsername)
	}

	if cfg.KafkaPassword != "pwd" {
		t.Fatalf("expected trimmed password, got %q", cfg.KafkaPassword)
	}
}

func TestLoadTreatsWhitespaceOnlyKafkaCredentialsAsMissing(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"KAFKA_USERNAME", "KAFKA_PASSWORD"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env[name] = " \r\n\t"

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error for a whitespace-only %s", name)
			}

			if !strings.Contains(err.Error(), name) {
				t.Fatalf("expected error to name %s, got %q", name, err.Error())
			}
		})
	}
}

func TestLoadDefaultsRecommendationMaxCandleAgeTo50Seconds(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 50*time.Second {
		t.Fatalf("expected default 50s, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadAllowsOverridingRecommendationMaxCandleAge(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["RECOMMENDATION_MAX_CANDLE_AGE"] = "45s"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 45*time.Second {
		t.Fatalf("expected 45s, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadRecommendationMaxCandleAgeZeroDisablesGuard(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["RECOMMENDATION_MAX_CANDLE_AGE"] = "0"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 0 {
		t.Fatalf("expected 0, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadRejectsUnparsableRecommendationMaxCandleAge(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["RECOMMENDATION_MAX_CANDLE_AGE"] = "abc"

	_, err := config.LoadFrom(lookupOf(env))
	if err == nil {
		t.Fatalf("expected an error for an unparsable duration")
	}

	if !strings.Contains(err.Error(), "RECOMMENDATION_MAX_CANDLE_AGE") {
		t.Fatalf("expected error to name RECOMMENDATION_MAX_CANDLE_AGE, got %q", err.Error())
	}
}

func TestLoadRejectsNegativeRecommendationMaxCandleAge(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["RECOMMENDATION_MAX_CANDLE_AGE"] = "-5s"

	_, err := config.LoadFrom(lookupOf(env))
	if err == nil {
		t.Fatalf("expected an error for a negative duration")
	}

	if !strings.Contains(err.Error(), "RECOMMENDATION_MAX_CANDLE_AGE") {
		t.Fatalf("expected error to name RECOMMENDATION_MAX_CANDLE_AGE, got %q", err.Error())
	}
}

func TestLoadDefaultsForVWAP(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.VWAP.Window != 30 {
		t.Fatalf("expected default window %d, got %d", 30, cfg.VWAP.Window)
	}

	if cfg.VWAP.MinCandles != 10 {
		t.Fatalf("expected default min candles %d, got %d", 10, cfg.VWAP.MinCandles)
	}

	if cfg.VWAP.EntryDeviation != 0.002 {
		t.Fatalf("expected default entry deviation %v, got %v", 0.002, cfg.VWAP.EntryDeviation)
	}

	if cfg.VWAP.ExitDeviation != 0.0005 {
		t.Fatalf("expected default exit deviation %v, got %v", 0.0005, cfg.VWAP.ExitDeviation)
	}

	if cfg.VWAP.EntryLots != 1 {
		t.Fatalf("expected default entry lots %d, got %d", 1, cfg.VWAP.EntryLots)
	}

	if !cfg.VWAP.AllowShort {
		t.Fatalf("expected default allow short %v, got %v", true, cfg.VWAP.AllowShort)
	}
}

func TestLoadAllowsOverridingVWAP(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["VWAP_WINDOW"] = "50"
	env["VWAP_MIN_CANDLES"] = "20"
	env["VWAP_ENTRY_DEVIATION"] = "0.01"
	env["VWAP_EXIT_DEVIATION"] = "0.002"
	env["VWAP_ENTRY_LOTS"] = "3"
	env["VWAP_ALLOW_SHORT"] = "false"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.VWAP.Window != 50 {
		t.Fatalf("expected window 50, got %d", cfg.VWAP.Window)
	}

	if cfg.VWAP.MinCandles != 20 {
		t.Fatalf("expected min candles 20, got %d", cfg.VWAP.MinCandles)
	}

	if cfg.VWAP.EntryDeviation != 0.01 {
		t.Fatalf("expected entry deviation 0.01, got %v", cfg.VWAP.EntryDeviation)
	}

	if cfg.VWAP.ExitDeviation != 0.002 {
		t.Fatalf("expected exit deviation 0.002, got %v", cfg.VWAP.ExitDeviation)
	}

	if cfg.VWAP.EntryLots != 3 {
		t.Fatalf("expected entry lots 3, got %d", cfg.VWAP.EntryLots)
	}

	if cfg.VWAP.AllowShort {
		t.Fatalf("expected allow short false, got %v", cfg.VWAP.AllowShort)
	}
}

func TestLoadRejectsUnparsableVWAPVars(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"VWAP_WINDOW", "VWAP_MIN_CANDLES", "VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION", "VWAP_ENTRY_LOTS", "VWAP_ALLOW_SHORT"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env[name] = "abc"

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error for an unparsable %s", name)
			}

			if !strings.Contains(err.Error(), name) {
				t.Fatalf("expected error to name %s, got %q", name, err.Error())
			}
		})
	}
}

func TestLoadRejectsNonFiniteVWAPDeviation(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION"} {
		for _, v := range []string{"NaN", "+Inf", "-Inf"} {
			t.Run(name+"/"+v, func(t *testing.T) {
				t.Parallel()

				env := requiredEnv()
				env[name] = v

				_, err := config.LoadFrom(lookupOf(env))
				if err == nil {
					t.Fatalf("expected an error for a non-finite %s", name)
				}

				if !strings.Contains(err.Error(), name) {
					t.Fatalf("expected error to name %s, got %q", name, err.Error())
				}
			})
		}
	}
}

func TestLoadRejectsBootstrapServersWithoutAnyAddress(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["KAFKA_BOOTSTRAP_SERVERS"] = " , ,"

	_, err := config.LoadFrom(lookupOf(env))
	if err == nil {
		t.Fatalf("expected an error when no bootstrap address is left after splitting")
	}

	if !strings.Contains(err.Error(), "KAFKA_BOOTSTRAP_SERVERS") {
		t.Fatalf("expected error to name KAFKA_BOOTSTRAP_SERVERS, got %q", err.Error())
	}
}

func TestLoadDefaultsForPostgres(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	want := config.Postgres{
		Host:     "postgres",
		Port:     5432,
		Database: "vwap",
		User:     "vwap_user",
		Password: "pg-secret",
		SSLMode:  "disable",
	}
	if cfg.Postgres != want {
		t.Fatalf("expected %+v, got %+v", want, cfg.Postgres)
	}
}

func TestLoadAllowsOverridingPostgresOptionalVars(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["POSTGRES_HOST"] = "db.internal"
	env["POSTGRES_PORT"] = "6543"
	env["POSTGRES_SSLMODE"] = "require"

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Postgres.Host != "db.internal" || cfg.Postgres.Port != 6543 || cfg.Postgres.SSLMode != "require" {
		t.Fatalf("unexpected postgres config: %+v", cfg.Postgres)
	}
}

func TestLoadRejectsInvalidPostgresPort(t *testing.T) {
	t.Parallel()

	for _, port := range []string{"abc", "5432.5", "0", "-1", "65536", "99999"} {
		t.Run(port, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env["POSTGRES_PORT"] = port

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error for POSTGRES_PORT=%q", port)
			}

			if !strings.Contains(err.Error(), "POSTGRES_PORT") {
				t.Fatalf("expected error to name POSTGRES_PORT, got %q", err.Error())
			}
		})
	}
}

func TestLoadAcceptsBoundaryPostgresPorts(t *testing.T) {
	t.Parallel()

	for _, port := range []string{"1", "65535"} {
		t.Run(port, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env["POSTGRES_PORT"] = port

			if _, err := config.LoadFrom(lookupOf(env)); err != nil {
				t.Fatalf("expected POSTGRES_PORT=%s to be valid, got %v", port, err)
			}
		})
	}
}

func TestLoadTrimsSurroundingWhitespaceOfPostgresSettings(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["POSTGRES_HOST"] = "  db.internal\n"
	env["POSTGRES_DB"] = " vwap_db\r\n"
	env["POSTGRES_USER"] = "\tvwap_owner "
	env["POSTGRES_SSLMODE"] = " verify-full "

	cfg, err := config.LoadFrom(lookupOf(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Postgres.Host != "db.internal" || cfg.Postgres.Database != "vwap_db" || cfg.Postgres.User != "vwap_owner" || cfg.Postgres.SSLMode != "verify-full" {
		t.Fatalf("expected trimmed postgres settings, got %+v", cfg.Postgres)
	}
}

func TestLoadTreatsWhitespaceOnlyPostgresNamesAsMissing(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"POSTGRES_DB", "POSTGRES_USER"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env[name] = " \r\n\t"

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error for a whitespace-only %s", name)
			}

			if !strings.Contains(err.Error(), name) {
				t.Fatalf("expected error to name %s, got %q", name, err.Error())
			}
		})
	}
}

func TestLoadErrorDoesNotLeakPostgresPassword(t *testing.T) {
	t.Parallel()

	env := requiredEnv()
	env["POSTGRES_PORT"] = "abc"

	_, err := config.LoadFrom(lookupOf(env))
	if err == nil {
		t.Fatalf("expected an error")
	}

	if strings.Contains(err.Error(), "pg-secret") {
		t.Fatalf("error leaked the postgres password: %q", err.Error())
	}
}
