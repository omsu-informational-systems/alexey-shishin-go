package config

import (
	"strings"
	"testing"
	"time"
)

func setAllRequiredEnv(t *testing.T) {
	t.Helper()

	required := map[string]string{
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
	for k, v := range required {
		t.Setenv(k, v)
	}
}

func TestLoadSucceedsWithAllRequiredVarsSet(t *testing.T) {
	setAllRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(cfg.KafkaBootstrapServers) != 2 || cfg.KafkaBootstrapServers[0] != "broker1:9094" || cfg.KafkaBootstrapServers[1] != "broker2:9094" {
		t.Fatalf("unexpected KafkaBootstrapServers: %v", cfg.KafkaBootstrapServers)
	}

	if cfg.TopicRegistrationRequest != defaultTopicRegistrationRequest {
		t.Fatalf("expected default registration request topic, got %q", cfg.TopicRegistrationRequest)
	}

	if cfg.TopicRegistrationResult != defaultTopicRegistrationResult {
		t.Fatalf("expected default registration result topic, got %q", cfg.TopicRegistrationResult)
	}

	if cfg.TopicHeartbeat != defaultTopicHeartbeat {
		t.Fatalf("expected default heartbeat topic, got %q", cfg.TopicHeartbeat)
	}

	if cfg.TopicRecommendationCreated != defaultTopicRecommendationCreated {
		t.Fatalf("expected default recommendation created topic, got %q", cfg.TopicRecommendationCreated)
	}
}

func TestLoadAllowsOverridingRecommendationCreatedTopic(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("TOPIC_RECOMMENDATION_CREATED", "custom.recommendation.created")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.TopicRecommendationCreated != "custom.recommendation.created" {
		t.Fatalf("expected overridden topic, got %q", cfg.TopicRecommendationCreated)
	}
}

func TestLoadEachRequiredVarMissingNamesItInError(t *testing.T) {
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
			setAllRequiredEnv(t)
			t.Setenv(missing, "")

			_, err := Load()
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
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "")

	_, err := Load()
	if err == nil {
		t.Fatalf("expected an error, got nil")
	}
}

func TestLoadDefaultsForOptionalFields(t *testing.T) {
	setAllRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Port != defaultPort {
		t.Fatalf("expected default port %q, got %q", defaultPort, cfg.Port)
	}

	if cfg.ServiceName != defaultServiceName {
		t.Fatalf("expected default service name %q, got %q", defaultServiceName, cfg.ServiceName)
	}

	if cfg.Description != "" {
		t.Fatalf("expected empty description by default, got %q", cfg.Description)
	}
}

func TestLoadTrimsSurroundingWhitespaceOfKafkaCredentials(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("KAFKA_USERNAME", "  student\n")
	t.Setenv("KAFKA_PASSWORD", "\tpwd \r\n")

	cfg, err := Load()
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
	for _, name := range []string{"KAFKA_USERNAME", "KAFKA_PASSWORD"} {
		t.Run(name, func(t *testing.T) {
			setAllRequiredEnv(t)
			t.Setenv(name, " \r\n\t")

			_, err := Load()
			if err == nil {
				t.Fatalf("expected an error for a whitespace-only %s", name)
			}

			if !strings.Contains(err.Error(), name) {
				t.Fatalf("expected error to name %s, got %q", name, err.Error())
			}
		})
	}
}

func TestLoadDefaultsRecommendationMaxCandleAgeTo20Seconds(t *testing.T) {
	setAllRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 20*time.Second {
		t.Fatalf("expected default 20s, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadAllowsOverridingRecommendationMaxCandleAge(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("RECOMMENDATION_MAX_CANDLE_AGE", "45s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 45*time.Second {
		t.Fatalf("expected 45s, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadRecommendationMaxCandleAgeZeroDisablesGuard(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("RECOMMENDATION_MAX_CANDLE_AGE", "0")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.RecommendationMaxCandleAge != 0 {
		t.Fatalf("expected 0, got %v", cfg.RecommendationMaxCandleAge)
	}
}

func TestLoadRejectsUnparsableRecommendationMaxCandleAge(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("RECOMMENDATION_MAX_CANDLE_AGE", "abc")

	_, err := Load()
	if err == nil {
		t.Fatalf("expected an error for an unparsable duration")
	}

	if !strings.Contains(err.Error(), "RECOMMENDATION_MAX_CANDLE_AGE") {
		t.Fatalf("expected error to name RECOMMENDATION_MAX_CANDLE_AGE, got %q", err.Error())
	}
}

func TestLoadRejectsNegativeRecommendationMaxCandleAge(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("RECOMMENDATION_MAX_CANDLE_AGE", "-5s")

	_, err := Load()
	if err == nil {
		t.Fatalf("expected an error for a negative duration")
	}

	if !strings.Contains(err.Error(), "RECOMMENDATION_MAX_CANDLE_AGE") {
		t.Fatalf("expected error to name RECOMMENDATION_MAX_CANDLE_AGE, got %q", err.Error())
	}
}

func TestLoadDefaultsForVWAP(t *testing.T) {
	setAllRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.VWAP.Window != defaultVWAPWindow {
		t.Fatalf("expected default window %d, got %d", defaultVWAPWindow, cfg.VWAP.Window)
	}

	if cfg.VWAP.MinCandles != defaultVWAPMinCandles {
		t.Fatalf("expected default min candles %d, got %d", defaultVWAPMinCandles, cfg.VWAP.MinCandles)
	}

	if cfg.VWAP.EntryDeviation != defaultVWAPEntryDeviation {
		t.Fatalf("expected default entry deviation %v, got %v", defaultVWAPEntryDeviation, cfg.VWAP.EntryDeviation)
	}

	if cfg.VWAP.ExitDeviation != defaultVWAPExitDeviation {
		t.Fatalf("expected default exit deviation %v, got %v", defaultVWAPExitDeviation, cfg.VWAP.ExitDeviation)
	}

	if cfg.VWAP.EntryLots != defaultVWAPEntryLots {
		t.Fatalf("expected default entry lots %d, got %d", defaultVWAPEntryLots, cfg.VWAP.EntryLots)
	}

	if cfg.VWAP.AllowShort != defaultVWAPAllowShort {
		t.Fatalf("expected default allow short %v, got %v", defaultVWAPAllowShort, cfg.VWAP.AllowShort)
	}
}

func TestLoadAllowsOverridingVWAP(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("VWAP_WINDOW", "50")
	t.Setenv("VWAP_MIN_CANDLES", "20")
	t.Setenv("VWAP_ENTRY_DEVIATION", "0.01")
	t.Setenv("VWAP_EXIT_DEVIATION", "0.002")
	t.Setenv("VWAP_ENTRY_LOTS", "3")
	t.Setenv("VWAP_ALLOW_SHORT", "false")

	cfg, err := Load()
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

	if cfg.VWAP.AllowShort != false {
		t.Fatalf("expected allow short false, got %v", cfg.VWAP.AllowShort)
	}
}

func TestLoadRejectsUnparsableVWAPVars(t *testing.T) {
	for _, name := range []string{"VWAP_WINDOW", "VWAP_MIN_CANDLES", "VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION", "VWAP_ENTRY_LOTS", "VWAP_ALLOW_SHORT"} {
		t.Run(name, func(t *testing.T) {
			setAllRequiredEnv(t)
			t.Setenv(name, "abc")

			_, err := Load()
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
	for _, name := range []string{"VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION"} {
		for _, v := range []string{"NaN", "+Inf", "-Inf"} {
			t.Run(name+"/"+v, func(t *testing.T) {
				setAllRequiredEnv(t)
				t.Setenv(name, v)

				_, err := Load()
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
	setAllRequiredEnv(t)
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", " , ,")

	_, err := Load()
	if err == nil {
		t.Fatalf("expected an error when no bootstrap address is left after splitting")
	}

	if !strings.Contains(err.Error(), "KAFKA_BOOTSTRAP_SERVERS") {
		t.Fatalf("expected error to name KAFKA_BOOTSTRAP_SERVERS, got %q", err.Error())
	}
}

func clearOptionalPostgresEnv(t *testing.T) {
	t.Helper()

	for _, name := range []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_SSLMODE"} {
		t.Setenv(name, "")
	}
}

func TestLoadDefaultsForPostgres(t *testing.T) {
	setAllRequiredEnv(t)
	clearOptionalPostgresEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	want := Postgres{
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
	setAllRequiredEnv(t)
	t.Setenv("POSTGRES_HOST", "db.internal")
	t.Setenv("POSTGRES_PORT", "6543")
	t.Setenv("POSTGRES_SSLMODE", "require")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Postgres.Host != "db.internal" || cfg.Postgres.Port != 6543 || cfg.Postgres.SSLMode != "require" {
		t.Fatalf("unexpected postgres config: %+v", cfg.Postgres)
	}
}

func TestLoadRejectsInvalidPostgresPort(t *testing.T) {
	for _, port := range []string{"abc", "5432.5", "0", "-1", "65536", "99999"} {
		t.Run(port, func(t *testing.T) {
			setAllRequiredEnv(t)
			t.Setenv("POSTGRES_PORT", port)

			_, err := Load()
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
	for _, port := range []string{"1", "65535"} {
		t.Run(port, func(t *testing.T) {
			setAllRequiredEnv(t)
			t.Setenv("POSTGRES_PORT", port)

			if _, err := Load(); err != nil {
				t.Fatalf("expected POSTGRES_PORT=%s to be valid, got %v", port, err)
			}
		})
	}
}

func TestLoadTrimsSurroundingWhitespaceOfPostgresSettings(t *testing.T) {
	setAllRequiredEnv(t)
	t.Setenv("POSTGRES_HOST", "  db.internal\n")
	t.Setenv("POSTGRES_DB", " vwap_db\r\n")
	t.Setenv("POSTGRES_USER", "\tvwap_owner ")
	t.Setenv("POSTGRES_SSLMODE", " verify-full ")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Postgres.Host != "db.internal" || cfg.Postgres.Database != "vwap_db" || cfg.Postgres.User != "vwap_owner" || cfg.Postgres.SSLMode != "verify-full" {
		t.Fatalf("expected trimmed postgres settings, got %+v", cfg.Postgres)
	}
}

func TestLoadTreatsWhitespaceOnlyPostgresNamesAsMissing(t *testing.T) {
	for _, name := range []string{"POSTGRES_DB", "POSTGRES_USER"} {
		t.Run(name, func(t *testing.T) {
			setAllRequiredEnv(t)
			t.Setenv(name, " \r\n\t")

			_, err := Load()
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
	setAllRequiredEnv(t)
	t.Setenv("POSTGRES_PORT", "abc")

	_, err := Load()
	if err == nil {
		t.Fatalf("expected an error")
	}

	if strings.Contains(err.Error(), "pg-secret") {
		t.Fatalf("error leaked the postgres password: %q", err.Error())
	}
}
