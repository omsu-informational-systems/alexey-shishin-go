package config_test

import (
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
)

func envWithVersion(version string) map[string]string {
	env := requiredEnv()
	env["SERVICE_VERSION"] = version

	return env
}

func TestLoadDefaultsServiceVersionWhenUnsetEmptyOrBlank(t *testing.T) {
	t.Parallel()

	unset := requiredEnv()

	for name, env := range map[string]map[string]string{
		"unset": unset,
		"empty": envWithVersion(""),
		"blank": envWithVersion(" \t\r\n"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.LoadFrom(lookupOf(env))
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}

			if cfg.ServiceVersion != "0.1.0" {
				t.Fatalf("expected default version %q, got %q", "0.1.0", cfg.ServiceVersion)
			}
		})
	}
}

func TestLoadAcceptsSemVerVersions(t *testing.T) {
	t.Parallel()

	valid := []string{
		"0.0.0",
		"1.0.0",
		"1.2.3-rc.1",
		"1.2.3+build.5",
		"10.20.30-alpha.1+meta",
		"1.0.0-0",
		"1.0.0-x-y-z.--",
		"1.0.0-alpha-a.b-c-somethinglong+build.1-aef.1-its-okay",
		"1.0.0+0.build.1-rc.10000aaa-kk-0.1",
		"1.0.0-0A.is.legal",
	}

	for _, version := range valid {
		t.Run(version, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.LoadFrom(lookupOf(envWithVersion(version)))
			if err != nil {
				t.Fatalf("expected %q to be accepted, got %v", version, err)
			}

			if cfg.ServiceVersion != version {
				t.Fatalf("expected version %q, got %q", version, cfg.ServiceVersion)
			}
		})
	}
}

func TestLoadTrimsSurroundingWhitespaceOfServiceVersion(t *testing.T) {
	t.Parallel()

	cfg, err := config.LoadFrom(lookupOf(envWithVersion("  1.2.3-rc.1\n")))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.ServiceVersion != "1.2.3-rc.1" {
		t.Fatalf("expected trimmed version, got %q", cfg.ServiceVersion)
	}
}

func TestLoadRejectsInvalidServiceVersion(t *testing.T) {
	t.Parallel()

	invalid := []string{
		"v1.0.0",
		"V1.0.0",
		"1.0",
		"1",
		"01.0.0",
		"1.01.0",
		"1.0.01",
		"1.0.0-",
		"1.0.0+",
		"1.0.0-01",
		"1.0.0-alpha..1",
		"1.0.0-alpha_beta",
		"1.0.0+build..1",
		"1.0.0.0",
		"latest",
		"1.0.0 beta",
		"1.0.0\nbeta",
		"-1.0.0",
		"1.0.0-rc.1+",
	}

	for _, version := range invalid {
		t.Run(version, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.LoadFrom(lookupOf(envWithVersion(version)))
			if err == nil {
				t.Fatalf("expected %q to be rejected", version)
			}

			if cfg.ServiceVersion != "" || cfg.Port != "" {
				t.Fatalf("expected zero Config on error, got %+v", cfg)
			}
		})
	}
}

func TestLoadServiceVersionErrorNamesVariableAndQuotesValue(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFrom(lookupOf(envWithVersion("v1.0.0")))
	if err == nil {
		t.Fatalf("expected an error")
	}

	for _, want := range []string{"SERVICE_VERSION", "SemVer 2.0.0", `"v1.0.0"`} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected error to contain %q, got %q", want, err.Error())
		}
	}
}

func TestLoadServiceVersionErrorQuotesTrimmedValue(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFrom(lookupOf(envWithVersion("  v1.0.0\n")))
	if err == nil {
		t.Fatalf("expected an error")
	}

	if !strings.Contains(err.Error(), `"v1.0.0"`) {
		t.Fatalf("expected error to quote trimmed value, got %q", err.Error())
	}
}

func TestLoadServiceVersionIsCheckedBeforeOtherVariables(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFrom(lookupOf(map[string]string{"SERVICE_VERSION": "latest"}))
	if err == nil {
		t.Fatalf("expected an error")
	}

	if !strings.Contains(err.Error(), "SERVICE_VERSION") {
		t.Fatalf("expected SERVICE_VERSION error first, got %q", err.Error())
	}
}
