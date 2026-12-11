package brokertest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

var errQueueEmpty = errors.New("no more fake messages queued")

type Consumer struct {
	Queue          []broker.Message
	FetchErr       error
	CommitErr      error
	Primed         *broker.Message
	ReadyResult    bool
	BlockWhenEmpty bool

	mu      sync.Mutex
	commits []broker.Message
	closes  int
}

func (c *Consumer) Fetch(ctx context.Context) (broker.Message, error) {
	c.mu.Lock()

	if c.FetchErr != nil {
		c.mu.Unlock()

		return broker.Message{}, c.FetchErr
	}

	if len(c.Queue) > 0 {
		msg := c.Queue[0]
		c.Queue = c.Queue[1:]

		c.mu.Unlock()

		return msg, nil
	}

	c.mu.Unlock()

	if !c.BlockWhenEmpty {
		return broker.Message{}, errQueueEmpty
	}

	<-ctx.Done()

	return broker.Message{}, ctx.Err()
}

func (c *Consumer) Commit(_ context.Context, msg broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.commits = append(c.commits, msg)

	return c.CommitErr
}

func (c *Consumer) Prime(context.Context) (broker.Message, bool) {
	if c.Primed != nil {
		return *c.Primed, true
	}

	return broker.Message{}, false
}

func (c *Consumer) Ready() bool { return c.ReadyResult }

func (c *Consumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closes++

	return nil
}

func (c *Consumer) Commits() []broker.Message {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]broker.Message(nil), c.commits...)
}

func (c *Consumer) Closes() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.closes
}

type Opener struct {
	Consumer broker.Consumer
	Err      error

	mu    sync.Mutex
	specs []broker.ConsumerSpec
}

func (o *Opener) OpenConsumer(_ context.Context, spec broker.ConsumerSpec) (broker.Consumer, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.specs = append(o.specs, spec)

	return o.Consumer, o.Err
}

func (o *Opener) Specs() []broker.ConsumerSpec {
	o.mu.Lock()
	defer o.mu.Unlock()

	return append([]broker.ConsumerSpec(nil), o.specs...)
}

func EnvelopeMessage(t *testing.T, topic string, env *events.Envelope) broker.Message {
	t.Helper()

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture envelope: %v", err)
	}

	return broker.Message{Topic: topic, Value: raw}
}
