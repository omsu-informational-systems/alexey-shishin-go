package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

var ErrNoBrokers = errors.New("broker: no brokers configured")

type Consumer interface {
	Fetch(ctx context.Context) (kafka.Message, error)
	Commit(ctx context.Context, msg kafka.Message) error
	Prime(ctx context.Context) (kafka.Message, bool)
	Ready() bool
	Close() error
}

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

type ConsumerParams struct {
	Brokers     []string
	Topic       string
	GroupID     string
	Dialer      *kafka.Dialer
	Logger      *slog.Logger
	Liveness    *LivenessChecker
	MaxAttempts int
	BackoffMin  time.Duration
	BackoffMax  time.Duration
}

type KafkaConsumer struct {
	reader      messageReader
	topic       string
	groupID     string
	maxAttempts int
	backoffMin  time.Duration
	backoffMax  time.Duration
	logger      *slog.Logger
	liveness    *LivenessChecker
	ready       atomic.Bool
}

func NewKafkaConsumer(ctx context.Context, params ConsumerParams) (*KafkaConsumer, error) {
	if len(params.Brokers) == 0 {
		return nil, ErrNoBrokers
	}

	verify := func(ctx context.Context) error {
		return verifyTopicExists(ctx, params.Dialer, params.Brokers, params.Topic)
	}
	if err := awaitTopic(ctx, params, verify); err != nil {
		return nil, fmt.Errorf("broker: wait for topic %q: %w", params.Topic, err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     params.Brokers,
		Topic:       params.Topic,
		GroupID:     params.GroupID,
		Dialer:      params.Dialer,
		StartOffset: kafka.FirstOffset,
	})

	return newKafkaConsumer(reader, params.Topic, params.GroupID, params.Logger, params.Liveness, params.MaxAttempts, params.BackoffMin, params.BackoffMax), nil
}

func awaitTopic(ctx context.Context, params ConsumerParams, verify func(context.Context) error) error {
	logger := params.Logger
	if logger == nil {
		logger = slog.Default()
	}

	failed := false
	for attempt := 1; ; attempt++ {
		err := verify(ctx)
		if err == nil {
			if failed && params.Liveness != nil {
				params.Liveness.Record(nil)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		failed = true
		if params.Liveness != nil {
			params.Liveness.Record(err)
		}
		delay := backoffDuration(attempt, params.BackoffMin, params.BackoffMax)
		logger.Warn("kafka topic check failed, retrying",
			"topic", params.Topic, "attempt", attempt, "retryIn", delay.String(), "error", err.Error())

		if sleepErr := sleepOrDone(ctx, delay); sleepErr != nil {
			return sleepErr
		}
	}
}

func newKafkaConsumer(reader messageReader, topic, groupID string, logger *slog.Logger, liveness *LivenessChecker, maxAttempts int, backoffMin, backoffMax time.Duration) *KafkaConsumer {
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	return &KafkaConsumer{
		reader:      reader,
		topic:       topic,
		groupID:     groupID,
		maxAttempts: maxAttempts,
		backoffMin:  backoffMin,
		backoffMax:  backoffMax,
		logger:      logger,
		liveness:    liveness,
	}
}

func (c *KafkaConsumer) log() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

func (c *KafkaConsumer) Prime(ctx context.Context) (kafka.Message, bool) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return kafka.Message{}, false
	}
	if c.liveness != nil {
		c.liveness.Record(nil)
	}
	return msg, true
}

func (c *KafkaConsumer) Fetch(ctx context.Context) (kafka.Message, error) {
	var lastErr error
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		msg, err := c.reader.FetchMessage(ctx)
		if err == nil {
			if c.liveness != nil {
				c.liveness.Record(nil)
			}
			return msg, nil
		}
		lastErr = err

		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
			break
		}

		c.log().Warn("kafka fetch failed, retrying",
			"topic", c.topic, "groupId", c.groupID, "attempt", attempt, "error", err.Error())

		if attempt == c.maxAttempts {
			break
		}
		if sleepErr := sleepOrDone(ctx, backoffDuration(attempt, c.backoffMin, c.backoffMax)); sleepErr != nil {
			lastErr = sleepErr
			break
		}
	}

	if c.liveness != nil && ctx.Err() == nil {
		c.liveness.Record(lastErr)
	}
	return kafka.Message{}, fmt.Errorf("broker: fetch from %s: %w", c.topic, lastErr)
}

func (c *KafkaConsumer) Commit(ctx context.Context, msg kafka.Message) error {
	var lastErr error
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		lastErr = c.reader.CommitMessages(ctx, msg)
		if lastErr == nil {
			return nil
		}

		if errors.Is(lastErr, context.Canceled) || errors.Is(lastErr, context.DeadlineExceeded) {
			break
		}

		c.log().Warn("kafka commit failed, retrying",
			"topic", c.topic, "groupId", c.groupID, "attempt", attempt, "error", lastErr.Error())

		if attempt == c.maxAttempts {
			break
		}
		if sleepErr := sleepOrDone(ctx, backoffDuration(attempt, c.backoffMin, c.backoffMax)); sleepErr != nil {
			lastErr = sleepErr
			break
		}
	}

	return fmt.Errorf("broker: commit to %s: %w", c.topic, lastErr)
}

func (c *KafkaConsumer) Ready() bool {
	if c.ready.Load() {
		return true
	}
	if c.reader.Stats().Rebalances > 0 {
		c.ready.Store(true)
		return true
	}
	return false
}

func (c *KafkaConsumer) Close() error {
	return c.reader.Close()
}

func verifyTopicExists(ctx context.Context, dialer *kafka.Dialer, brokers []string, topic string) error {
	if len(brokers) == 0 {
		return ErrNoBrokers
	}
	if dialer == nil {
		dialer = kafka.DefaultDialer
	}

	failures := make([]string, 0, len(brokers))
	for _, addr := range brokers {
		err := verifyTopicOnBroker(ctx, dialer, addr, topic)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		failures = append(failures, fmt.Sprintf("%s: %v", addr, err))
	}
	return errors.New(strings.Join(failures, "; "))
}

func verifyTopicOnBroker(ctx context.Context, dialer *kafka.Dialer, addr, topic string) error {
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(defaultDialTimeout)); err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	partitions, err := conn.ReadPartitions(topic)
	if err != nil {
		return fmt.Errorf("read partitions: %w", err)
	}
	if len(partitions) == 0 {
		return fmt.Errorf("topic has no partitions")
	}
	return nil
}
