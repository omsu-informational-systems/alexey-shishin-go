package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

var ErrNoBrokers = errors.New("broker: no brokers configured")

var ErrUncommittable = errors.New("broker: message has no source offset and cannot be committed")

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

type StartOffset int

const (
	FirstOffset StartOffset = iota + 1
	LastOffset
)

func (o StartOffset) kafkaOffset() int64 {
	if o == LastOffset {
		return kafka.LastOffset
	}

	return kafka.FirstOffset
}

type ConsumerParams struct {
	Brokers        []string
	Topic          string
	GroupID        string
	Dialer         *kafka.Dialer
	Logger         *slog.Logger
	Liveness       LivenessRecorder
	MaxAttempts    int
	BackoffMin     time.Duration
	BackoffMax     time.Duration
	StartOffset    StartOffset
	CommitInterval time.Duration
}

func readerConfig(params *ConsumerParams) kafka.ReaderConfig {
	return kafka.ReaderConfig{
		Brokers:        params.Brokers,
		Topic:          params.Topic,
		GroupID:        params.GroupID,
		Dialer:         params.Dialer,
		StartOffset:    params.StartOffset.kafkaOffset(),
		CommitInterval: params.CommitInterval,
		ErrorLogger:    errorLogger(params.Logger, params.Liveness, "consumer", params.Topic),
	}
}

type KafkaConsumer struct {
	reader      messageReader
	topic       string
	groupID     string
	maxAttempts int
	backoffMin  time.Duration
	backoffMax  time.Duration
	logger      *slog.Logger
	liveness    LivenessRecorder
	ready       atomic.Bool
	closeOnce   sync.Once
	closeErr    error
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

	reader := kafka.NewReader(readerConfig(&params))

	return newConsumer(
		reader, params.Topic, params.GroupID, params.Logger, params.Liveness,
		params.MaxAttempts, params.BackoffMin, params.BackoffMax,
	), nil
}

func errorLogger(logger *slog.Logger, liveness LivenessRecorder, role, topic string) kafka.LoggerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	return func(format string, args ...any) {
		err := fmt.Errorf(format, args...)
		logger.Warn("kafka client error", "role", role, "topic", topic, "error", err.Error())
		recordIfSet(liveness, err)
	}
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
			if failed {
				recordIfSet(params.Liveness, nil)
			}

			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		failed = true

		recordIfSet(params.Liveness, err)
		delay := retry.Backoff(attempt, params.BackoffMin, params.BackoffMax)
		logger.Warn("kafka topic check failed, retrying",
			"topic", params.Topic, "attempt", attempt, "retryIn", delay.String(), "error", err.Error())

		if sleepErr := retry.SleepOrDone(ctx, delay); sleepErr != nil {
			return sleepErr
		}
	}
}

func newConsumer(
	reader messageReader, topic, groupID string, logger *slog.Logger, liveness LivenessRecorder,
	maxAttempts int, backoffMin, backoffMax time.Duration,
) *KafkaConsumer {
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

func (c *KafkaConsumer) Prime(ctx context.Context) (Message, bool) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return Message{}, false
	}

	recordIfSet(c.liveness, nil)

	return messageFromKafka(msg), true
}

func (c *KafkaConsumer) Fetch(ctx context.Context) (Message, error) {
	var lastErr error

	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		msg, err := c.reader.FetchMessage(ctx)
		if err == nil {
			recordIfSet(c.liveness, nil)

			return messageFromKafka(msg), nil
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

		if sleepErr := retry.SleepOrDone(ctx, retry.Backoff(attempt, c.backoffMin, c.backoffMax)); sleepErr != nil {
			lastErr = sleepErr

			break
		}
	}

	if ctx.Err() == nil {
		recordIfSet(c.liveness, lastErr)
	}

	return Message{}, fmt.Errorf("broker: fetch from %s: %w", c.topic, lastErr)
}

func (c *KafkaConsumer) Commit(ctx context.Context, msg Message) error {
	if !msg.committable() {
		return ErrUncommittable
	}

	var lastErr error
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		lastErr = c.reader.CommitMessages(ctx, msg.source)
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

		if sleepErr := retry.SleepOrDone(ctx, retry.Backoff(attempt, c.backoffMin, c.backoffMax)); sleepErr != nil {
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
	c.closeOnce.Do(func() {
		c.closeErr = c.reader.Close()
		if c.closeErr == nil {
			recordIfSet(c.liveness, nil)
		}
	})

	return c.closeErr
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
	defer func() { _ = conn.Close() }()

	if deadlineErr := conn.SetDeadline(time.Now().Add(defaultDialTimeout)); deadlineErr != nil {
		return fmt.Errorf("set deadline: %w", deadlineErr)
	}

	partitions, err := conn.ReadPartitions(topic)
	if err != nil {
		return fmt.Errorf("read partitions: %w", err)
	}

	if len(partitions) == 0 {
		return errors.New("topic has no partitions")
	}

	return nil
}
