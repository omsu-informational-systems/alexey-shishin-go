package broker

import (
	"context"
	"log/slog"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

const UnavailableDetails = unavailableDetails

func NewTestConsumer(
	reader messageReader, topic, groupID string, logger *slog.Logger, liveness LivenessRecorder,
	maxAttempts int, backoffMin, backoffMax time.Duration,
) *KafkaConsumer {
	return newConsumer(reader, topic, groupID, logger, liveness, maxAttempts, backoffMin, backoffMax)
}

func NewTestProducer(
	writer messageWriter, logger *slog.Logger, liveness LivenessRecorder,
	maxAttempts int, backoffMin, backoffMax time.Duration,
) *KafkaProducer {
	return newProducer(writer, logger, liveness, maxAttempts, backoffMin, backoffMax)
}

func VerifyKafkaTopicExists(ctx context.Context, dialer *kafka.Dialer, brokers []string, topic string) error {
	return verifyTopicExists(ctx, dialer, brokers, topic)
}

func AwaitKafkaTopic(ctx context.Context, params ConsumerParams, verify func(context.Context) error) error {
	return awaitTopic(ctx, params, verify)
}

func NewTestErrorLogger(logger *slog.Logger, liveness LivenessRecorder, role, topic string) kafka.LoggerFunc {
	return errorLogger(logger, liveness, role, topic)
}

func ReaderConfigOf(params ConsumerParams) kafka.ReaderConfig {
	return readerConfig(&params)
}

func DecodeKafkaMessage(m kafka.Message) Message {
	return messageFromKafka(m)
}

func (m Message) IsCommittable() bool {
	return m.committable()
}

func (m Message) SourceOffset() int64 {
	return m.source.Offset
}

func (m Message) SourcePartition() int {
	return m.source.Partition
}

func (p *KafkaProducer) TestWriter() any {
	return p.writer
}

func (c *Client) SetOpener(open func(context.Context, ConsumerParams) (Consumer, error)) {
	c.open = open
}
