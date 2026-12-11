package broker_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func TestNewDialerBuildsSCRAMSHA256Mechanism(t *testing.T) {
	t.Parallel()

	dialer, err := broker.NewDialer(broker.Credentials{Username: "student", Password: "pwd"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if dialer.SASLMechanism == nil {
		t.Fatalf("expected SASL mechanism to be set")
	}

	if dialer.SASLMechanism.Name() != "SCRAM-SHA-256" {
		t.Fatalf("expected SCRAM-SHA-256, got %q", dialer.SASLMechanism.Name())
	}

	if dialer.TLS == nil {
		t.Fatalf("expected TLS to be enabled for the dialer")
	}
}

func TestNewTransportBuildsSCRAMSHA256Mechanism(t *testing.T) {
	t.Parallel()

	transport, err := broker.NewTransport(broker.Credentials{Username: "student", Password: "pwd"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if transport.SASL == nil {
		t.Fatalf("expected SASL mechanism to be set")
	}

	if transport.SASL.Name() != "SCRAM-SHA-256" {
		t.Fatalf("expected SCRAM-SHA-256, got %q", transport.SASL.Name())
	}

	if transport.TLS == nil {
		t.Fatalf("expected TLS to be enabled for the transport")
	}
}

func TestCredentialErrorsNeverLeakUsernameOrPassword(t *testing.T) {
	t.Parallel()

	cases := map[string]broker.Credentials{
		"control char in password": {Username: "user-ABC", Password: "pass-XYZ\x07tail"},
		"line break in password":   {Username: "user-ABC", Password: "pass-XYZ\r\ntail"},
		"control char in username": {Username: "user-ABC\x07tail", Password: "pass-XYZ"},
	}

	builders := map[string]func(broker.Credentials) error{
		"dialer": func(c broker.Credentials) error {
			_, err := broker.NewDialer(c)

			return err
		},
		"transport": func(c broker.Credentials) error {
			_, err := broker.NewTransport(c)

			return err
		},
	}

	for caseName, creds := range cases {
		for builderName, build := range builders {
			t.Run(builderName+"/"+caseName, func(t *testing.T) {
				t.Parallel()

				err := build(creds)
				if err == nil {
					t.Fatalf("expected an error for credentials SASLprep rejects")
				}

				text := err.Error()
				for _, secret := range []string{creds.Username, creds.Password, "ABC", "XYZ", "tail"} {
					if strings.Contains(text, secret) {
						t.Fatalf("error text leaks credential material %q: %q", secret, text)
					}
				}

				if !errors.Is(err, broker.ErrInvalidCredentials) {
					t.Fatalf("expected broker.ErrInvalidCredentials, got %v", err)
				}

				if errors.Unwrap(err) != nil {
					t.Fatalf("expected the library error not to be wrapped, got %v", errors.Unwrap(err))
				}
			})
		}
	}
}

func TestGroupIDAddsSuffixKeepingBaseUnique(t *testing.T) {
	t.Parallel()

	base := "student-vwap"
	registration := broker.GroupID(base, "registration")
	candles := broker.GroupID(base, "candles")

	if registration == candles {
		t.Fatalf("expected distinct group ids, got the same value %q", registration)
	}

	if registration != "student-vwap.registration" {
		t.Fatalf("unexpected registration group id: %q", registration)
	}

	if candles != "student-vwap.candles" {
		t.Fatalf("unexpected candles group id: %q", candles)
	}
}
