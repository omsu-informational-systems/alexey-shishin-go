package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

var ErrClosed = errors.New("broker: client is closed")

type Consumer interface {
	Fetch(ctx context.Context) (Message, error)
	Commit(ctx context.Context, msg Message) error
	Prime(ctx context.Context) (Message, bool)
	Ready() bool
	Close() error
}

type ConsumerSpec struct {
	Topic          string
	GroupSuffix    string
	StartOffset    StartOffset
	CommitInterval time.Duration
	Liveness       LivenessRecorder
}

type ConsumerOpener interface {
	OpenConsumer(ctx context.Context, spec ConsumerSpec) (Consumer, error)
}

type EnvelopePublisher interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type ClientParams struct {
	Brokers  []string
	GroupID  string
	Dialer   *kafka.Dialer
	Producer *KafkaProducer
	Logger   *slog.Logger
}

type Client struct {
	brokers  []string
	groupID  string
	dialer   *kafka.Dialer
	producer *KafkaProducer
	logger   *slog.Logger
	open     func(ctx context.Context, params ConsumerParams) (Consumer, error)
	readers  closerSet
}

func NewClient(params ClientParams) *Client {
	return &Client{
		brokers:  params.Brokers,
		groupID:  params.GroupID,
		dialer:   params.Dialer,
		producer: params.Producer,
		logger:   params.Logger,
		open:     openKafkaConsumer,
		readers:  closerSet{logger: params.Logger},
	}
}

func openKafkaConsumer(ctx context.Context, params ConsumerParams) (Consumer, error) {
	consumer, err := NewKafkaConsumer(ctx, params)
	if err != nil {
		return nil, err
	}

	return consumer, nil
}

func (c *Client) OpenConsumer(ctx context.Context, spec ConsumerSpec) (Consumer, error) {
	consumer, err := c.open(ctx, ConsumerParams{
		Brokers:        c.brokers,
		Topic:          spec.Topic,
		GroupID:        GroupID(c.groupID, spec.GroupSuffix),
		Dialer:         c.dialer,
		Logger:         c.logger,
		Liveness:       spec.Liveness,
		StartOffset:    spec.StartOffset,
		CommitInterval: spec.CommitInterval,
	})
	if err != nil {
		return nil, err
	}

	if !c.readers.add(consumer) {
		return nil, ErrClosed
	}

	return consumer, nil
}

func (c *Client) Producer() EnvelopePublisher {
	return c.producer
}

func (c *Client) CloseConsumers() {
	c.readers.closeAll()
}

func (c *Client) Close() error {
	return c.producer.Close()
}

type closerSet struct {
	logger *slog.Logger
	mu     sync.Mutex
	closed bool
	items  []io.Closer
}

func (s *closerSet) add(closer io.Closer) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		if err := closer.Close(); err != nil {
			s.log().Warn("late reader close failed", "error", err.Error())
		}

		return false
	}

	s.items = append(s.items, closer)

	return true
}

func (s *closerSet) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.closed = true

	for _, closer := range s.items {
		if err := closer.Close(); err != nil {
			s.log().Warn("reader close failed", "error", err.Error())
		}
	}

	s.items = nil
}

func (s *closerSet) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}

	return slog.Default()
}
