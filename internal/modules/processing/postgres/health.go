package postgres

import (
	"context"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const unavailableDetails = "database unavailable"

type pinger interface {
	Ping(ctx context.Context) error
}

type HealthChecker struct {
	db pinger
}

func NewHealthChecker(db pinger) *HealthChecker {
	return &HealthChecker{db: db}
}

func (*HealthChecker) Name() string {
	return "postgres"
}

func (c *HealthChecker) Check(ctx context.Context) health.Component {
	if err := c.db.Ping(ctx); err != nil {
		return health.Component{Status: health.StatusDOWN, Details: unavailableDetails}
	}

	return health.Component{Status: health.StatusUP}
}
