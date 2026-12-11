package eventstest

import (
	"context"
	"sync"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type Producer struct {
	Err error

	mu       sync.Mutex
	produced []events.Envelope
	topics   []string
	keys     []string
}

func (p *Producer) Produce(_ context.Context, topic, key string, event events.Envelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.produced = append(p.produced, event)
	p.topics = append(p.topics, topic)
	p.keys = append(p.keys, key)

	return p.Err
}

func (p *Producer) Produced() []events.Envelope {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]events.Envelope(nil), p.produced...)
}

func (p *Producer) Topics() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]string(nil), p.topics...)
}

func (p *Producer) Keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]string(nil), p.keys...)
}
