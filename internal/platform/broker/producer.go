package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
)

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type ProducerParams struct {
	Brokers      []string
	Transport    *kafka.Transport
	Logger       *slog.Logger
	Liveness     livenessRecorder
	MaxAttempts  int
	BackoffMin   time.Duration
	BackoffMax   time.Duration
	BatchTimeout time.Duration
}

type KafkaProducer struct {
	writer      messageWriter
	maxAttempts int
	backoffMin  time.Duration
	backoffMax  time.Duration
	logger      *slog.Logger
	liveness    livenessRecorder
}

func NewKafkaProducer(params ProducerParams) *KafkaProducer {
	batchTimeout := params.BatchTimeout
	if batchTimeout <= 0 {
		batchTimeout = defaultBatchTimeout
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(params.Brokers...),
		Transport:              params.Transport,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: false,
		BatchSize:              1,
		BatchTimeout:           batchTimeout,
		ErrorLogger:            errorLogger(params.Logger, params.Liveness, "producer", ""),
	}

	return newProducer(writer, params.Logger, params.Liveness, params.MaxAttempts, params.BackoffMin, params.BackoffMax)
}

func newProducer(
	writer messageWriter, logger *slog.Logger, liveness livenessRecorder,
	maxAttempts int, backoffMin, backoffMax time.Duration,
) *KafkaProducer {
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	return &KafkaProducer{
		writer:      writer,
		maxAttempts: maxAttempts,
		backoffMin:  backoffMin,
		backoffMax:  backoffMax,
		logger:      logger,
		liveness:    liveness,
	}
}

func (p *KafkaProducer) log() *slog.Logger {
	if p.logger != nil {
		return p.logger
	}

	return slog.Default()
}

func (p *KafkaProducer) Produce(ctx context.Context, topic, key string, event events.Envelope) error {
	value, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("broker: marshal event %s: %w", event.EventType, err)
	}

	msg := kafka.Message{Topic: topic, Key: []byte(key), Value: value}

	var lastErr error
	for attempt := 1; attempt <= p.maxAttempts; attempt++ {
		lastErr = p.writer.WriteMessages(ctx, msg)
		if lastErr == nil {
			recordIfSet(p.liveness, nil)

			return nil
		}

		p.log().Warn("kafka produce failed, retrying",
			"eventId", event.EventID,
			"eventType", event.EventType,
			"correlationId", event.CorrelationID,
			"attempt", attempt,
			"error", lastErr.Error(),
		)

		if attempt == p.maxAttempts {
			break
		}

		if sleepErr := retry.SleepOrDone(ctx, retry.Backoff(attempt, p.backoffMin, p.backoffMax)); sleepErr != nil {
			lastErr = sleepErr

			break
		}
	}

	recordIfSet(p.liveness, lastErr)

	return fmt.Errorf("broker: produce to %s after %d attempts: %w", topic, p.maxAttempts, lastErr)
}

func (p *KafkaProducer) Close() error {
	return p.writer.Close()
}
