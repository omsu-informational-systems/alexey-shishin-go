package postgres

import (
	"context"

	"github.com/omsu-informational-systems/alexey-shishin/internal/health"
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

func (c *HealthChecker) Name() string {
	return "postgres"
}

func (c *HealthChecker) Check(ctx context.Context) (health.Status, string) {
	if err := c.db.Ping(ctx); err != nil {
		return health.StatusDOWN, unavailableDetails
	}

	return health.StatusUP, ""
}
