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
