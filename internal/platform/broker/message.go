package broker

import kafka "github.com/segmentio/kafka-go"

type Message struct {
	Key   []byte
	Value []byte
	Topic string

	source kafka.Message
}

func NewMessage(topic string, key, value []byte) Message {
	return Message{Topic: topic, Key: key, Value: value}
}

func messageFromKafka(m kafka.Message) Message {
	return Message{Key: m.Key, Value: m.Value, Topic: m.Topic, source: m}
}

func (m Message) committable() bool {
	return m.source.Topic != ""
}
