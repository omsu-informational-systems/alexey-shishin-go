package broker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewDialerBuildsSCRAMSHA256Mechanism(t *testing.T) {
	dialer, err := NewDialer(Credentials{Username: "student", Password: "pwd"})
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
	transport, err := NewTransport(Credentials{Username: "student", Password: "pwd"})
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
	cases := map[string]Credentials{
		"control char in password": {Username: "user-ABC", Password: "pass-XYZ\x07tail"},
		"line break in password":   {Username: "user-ABC", Password: "pass-XYZ\r\ntail"},
		"control char in username": {Username: "user-ABC\x07tail", Password: "pass-XYZ"},
	}

	builders := map[string]func(Credentials) error{
		"dialer": func(c Credentials) error {
			_, err := NewDialer(c)
			return err
		},
		"transport": func(c Credentials) error {
			_, err := NewTransport(c)
			return err
		},
	}

	for caseName, creds := range cases {
		for builderName, build := range builders {
			t.Run(builderName+"/"+caseName, func(t *testing.T) {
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
				if !errors.Is(err, ErrInvalidCredentials) {
					t.Fatalf("expected ErrInvalidCredentials, got %v", err)
				}
				if errors.Unwrap(err) != nil {
					t.Fatalf("expected the library error not to be wrapped, got %v", errors.Unwrap(err))
				}
			})
		}
	}
}

func TestGroupIDAddsSuffixKeepingBaseUnique(t *testing.T) {
	base := "student-vwap"
	registration := GroupID(base, "registration")
	candles := GroupID(base, "candles")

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

func TestBackoffDurationGrowsExponentiallyAndCaps(t *testing.T) {
	min := 100 * time.Millisecond
	max := 1 * time.Second

	if got := backoffDuration(1, min, max); got != min {
		t.Fatalf("attempt 1: expected %v, got %v", min, got)
	}
	if got := backoffDuration(2, min, max); got != 2*min {
		t.Fatalf("attempt 2: expected %v, got %v", 2*min, got)
	}
	if got := backoffDuration(3, min, max); got != 4*min {
		t.Fatalf("attempt 3: expected %v, got %v", 4*min, got)
	}
	if got := backoffDuration(10, min, max); got != max {
		t.Fatalf("attempt 10: expected capped at %v, got %v", max, got)
	}
}

func TestSleepOrDoneReturnsContextErrorWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := sleepOrDone(ctx, time.Second); err == nil {
		t.Fatalf("expected context error, got nil")
	}
}
