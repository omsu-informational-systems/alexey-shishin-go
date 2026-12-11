package broker

import (
	"context"
	"sync/atomic"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const unavailableDetails = "broker unavailable"

type livenessState struct {
	recorded bool
	err      error
}

type LivenessChecker struct {
	name  string
	state atomic.Value
}

func NewLivenessChecker(name string) *LivenessChecker {
	c := &LivenessChecker{name: name}
	c.state.Store(livenessState{})

	return c
}

func (c *LivenessChecker) Name() string {
	return c.name
}

func (c *LivenessChecker) Record(err error) {
	c.state.Store(livenessState{recorded: true, err: err})
}

func (c *LivenessChecker) Check(_ context.Context) health.Component {
	s, ok := c.state.Load().(livenessState)
	if !ok || !s.recorded {
		return health.Component{Status: health.StatusUNKNOWN}
	}

	if s.err != nil {
		return health.Component{Status: health.StatusDOWN, Details: unavailableDetails}
	}

	return health.Component{Status: health.StatusUP}
}
