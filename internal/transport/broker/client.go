package broker

import (
	"crypto/tls"
	"errors"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/scram"
)

const (
	defaultMaxAttempts  = 5
	defaultDialTimeout  = 10 * time.Second
	defaultBatchTimeout = 10 * time.Millisecond
)

var ErrInvalidCredentials = errors.New("broker: invalid KAFKA_USERNAME or KAFKA_PASSWORD")

type Credentials struct {
	Brokers  []string
	Username string
	Password string
}

func NewDialer(creds Credentials) (*kafka.Dialer, error) {
	mechanism, err := scram.Mechanism(scram.SHA256, creds.Username, creds.Password)
	if err != nil {
		return nil, ErrInvalidCredentials
	}

	return &kafka.Dialer{
		Timeout:       defaultDialTimeout,
		DualStack:     true,
		TLS:           &tls.Config{},
		SASLMechanism: mechanism,
	}, nil
}

func NewTransport(creds Credentials) (*kafka.Transport, error) {
	mechanism, err := scram.Mechanism(scram.SHA256, creds.Username, creds.Password)
	if err != nil {
		return nil, ErrInvalidCredentials
	}

	return &kafka.Transport{
		TLS:  &tls.Config{},
		SASL: mechanism,
	}, nil
}

func GroupID(base, suffix string) string {
	return base + "." + suffix
}
