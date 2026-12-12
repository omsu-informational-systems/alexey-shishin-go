package config_test

import (
	"reflect"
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

func defaultConfig() config.Config {
	return config.Config{
		Port:                       "8080",
		ServiceName:                "vwap-reversion",
		ServiceVersion:             "0.1.0",
		KafkaBootstrapServers:      []string{"broker1:9094", "broker2:9094"},
		KafkaUsername:              "student",
		KafkaPassword:              "pwd",
		KafkaGroupID:               "group-vwap-reversion",
		CandleTopic:                "market.candle.closed",
		TopicRegistrationRequest:   "account.registration.request",
		TopicRegistrationResult:    "account.registration.result",
		TopicHeartbeat:             "account.service.heartbeat",
		TopicRecommendationCreated: "strategy.recommendation.created",
		TopicRecommendationResult:  "strategy.recommendation.result",
		RecommendationMaxCandleAge: 50 * time.Second,
		AccountSecretKey:           "secret",
		AccountID:                  "acc-1",
		AccountName:                "vwap-account",
		GroupID:                    "teaching-group-1",
		StrategyID:                 "strategy-1",
		StrategyName:               "vwap-reversion",
		VWAP: config.VWAP{
			Window: 30, MinCandles: 10, EntryDeviation: 0.002, ExitDeviation: 0.0005, EntryLots: 1, AllowShort: true,
		},
		Postgres: config.Postgres{
			Host: "postgres", Port: 5432, Database: "vwap", User: "vwap_user", Password: "pg-secret", SSLMode: "disable",
		},
	}
}

func TestLoadAppliesDefaultsToRequiredEnvironment(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(requiredEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if want := defaultConfig(); !reflect.DeepEqual(cfg, want) {
		t.Fatalf("unexpected config\n got: %+v\nwant: %+v", cfg, want)
	}
}

func TestLoadAppliesOverridesToTheirFieldOnly(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		env   map[string]string
		apply func(*config.Config)
	}{
		"recommendation created topic": {
			env:   map[string]string{"TOPIC_RECOMMENDATION_CREATED": "custom.recommendation.created"},
			apply: func(c *config.Config) { c.TopicRecommendationCreated = "custom.recommendation.created" },
		},
		"recommendation result topic": {
			env:   map[string]string{"TOPIC_RECOMMENDATION_RESULT": "custom.recommendation.result"},
			apply: func(c *config.Config) { c.TopicRecommendationResult = "custom.recommendation.result" },
		},
		"max candle age": {
			env:   map[string]string{"RECOMMENDATION_MAX_CANDLE_AGE": "45s"},
			apply: func(c *config.Config) { c.RecommendationMaxCandleAge = 45 * time.Second },
		},
		"zero max candle age disables the guard": {
			env:   map[string]string{"RECOMMENDATION_MAX_CANDLE_AGE": "0"},
			apply: func(c *config.Config) { c.RecommendationMaxCandleAge = 0 },
		},
		"vwap": {
			env: map[string]string{
				"VWAP_WINDOW": "50", "VWAP_MIN_CANDLES": "20", "VWAP_ENTRY_DEVIATION": "0.01",
				"VWAP_EXIT_DEVIATION": "0.002", "VWAP_ENTRY_LOTS": "3", "VWAP_ALLOW_SHORT": "false",
			},
			apply: func(c *config.Config) {
				c.VWAP = config.VWAP{Window: 50, MinCandles: 20, EntryDeviation: 0.01, ExitDeviation: 0.002, EntryLots: 3}
			},
		},
		"postgres optional settings": {
			env: map[string]string{"POSTGRES_HOST": "db.internal", "POSTGRES_PORT": "6543", "POSTGRES_SSLMODE": "require"},
			apply: func(c *config.Config) {
				c.Postgres.Host, c.Postgres.Port, c.Postgres.SSLMode = "db.internal", 6543, "require"
			},
		},
		"lowest postgres port": {
			env:   map[string]string{"POSTGRES_PORT": "1"},
			apply: func(c *config.Config) { c.Postgres.Port = 1 },
		},
		"highest postgres port": {
			env:   map[string]string{"POSTGRES_PORT": "65535"},
			apply: func(c *config.Config) { c.Postgres.Port = 65535 },
		},
		"kafka credentials are trimmed": {
			env:   map[string]string{"KAFKA_USERNAME": "  student\n", "KAFKA_PASSWORD": "\tpwd \r\n"},
			apply: func(*config.Config) {},
		},
		"postgres settings are trimmed": {
			env: map[string]string{
				"POSTGRES_HOST": "  db.internal\n", "POSTGRES_DB": " vwap_db\r\n",
				"POSTGRES_USER": "\tvwap_owner ", "POSTGRES_SSLMODE": " verify-full ",
			},
			apply: func(c *config.Config) {
				c.Postgres.Host, c.Postgres.Database, c.Postgres.User, c.Postgres.SSLMode = "db.internal", "vwap_db", "vwap_owner", "verify-full"
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			for key, value := range tc.env {
				env[key] = value
			}

			cfg, err := config.LoadFrom(lookupOf(env))
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}

			want := defaultConfig()
			tc.apply(&want)

			if !reflect.DeepEqual(cfg, want) {
				t.Fatalf("unexpected config\n got: %+v\nwant: %+v", cfg, want)
			}
		})
	}
}

func TestLoadRejectsInvalidEnvironmentAndNamesTheVariable(t *testing.T) {
	t.Parallel()

	type invalid struct{ variable, value string }

	var cases []invalid

	for variable := range requiredEnv() {
		cases = append(cases, invalid{variable, ""})
	}

	for _, variable := range []string{"KAFKA_USERNAME", "KAFKA_PASSWORD", "POSTGRES_DB", "POSTGRES_USER"} {
		cases = append(cases, invalid{variable, " \r\n\t"})
	}

	for _, variable := range []string{"VWAP_WINDOW", "VWAP_MIN_CANDLES", "VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION", "VWAP_ENTRY_LOTS", "VWAP_ALLOW_SHORT"} {
		cases = append(cases, invalid{variable, "abc"})
	}

	for _, variable := range []string{"VWAP_ENTRY_DEVIATION", "VWAP_EXIT_DEVIATION"} {
		for _, value := range []string{"NaN", "+Inf", "-Inf"} {
			cases = append(cases, invalid{variable, value})
		}
	}

	for _, value := range []string{"abc", "5432.5", "0", "-1", "65536", "99999"} {
		cases = append(cases, invalid{"POSTGRES_PORT", value})
	}

	cases = append(cases,
		invalid{"RECOMMENDATION_MAX_CANDLE_AGE", "abc"},
		invalid{"RECOMMENDATION_MAX_CANDLE_AGE", "-5s"},
		invalid{"KAFKA_BOOTSTRAP_SERVERS", " , ,"},
	)

	for _, tc := range cases {
		t.Run(tc.variable+"="+tc.value, func(t *testing.T) {
			t.Parallel()

			env := requiredEnv()
			env[tc.variable] = tc.value

			_, err := config.LoadFrom(lookupOf(env))
			if err == nil {
				t.Fatalf("expected an error for %s=%q", tc.variable, tc.value)
			}

			if !strings.Contains(err.Error(), tc.variable) {
				t.Fatalf("expected error to name %s, got %q", tc.variable, err.Error())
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
