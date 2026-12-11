package messaging_test

import (
	"context"
	"sync"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type fakeRawProducer struct {
	mu       sync.Mutex
	produced []events.Envelope
	topics   []string
	keys     []string
	err      error
}

func (p *fakeRawProducer) Produce(_ context.Context, topic, key string, event events.Envelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.produced = append(p.produced, event)
	p.topics = append(p.topics, topic)
	p.keys = append(p.keys, key)

	return p.err
}

type dummyError struct{}

func (dummyError) Error() string { return "dummy produce error" }
