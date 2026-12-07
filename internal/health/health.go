package health

import "context"

type Status string

const (
	StatusUP       Status = "UP"
	StatusDOWN     Status = "DOWN"
	StatusUNKNOWN  Status = "UNKNOWN"
	StatusDEGRADED Status = "DEGRADED"
)

type Component struct {
	Status  Status `json:"status"`
	Details string `json:"details,omitempty"`
}

type Checker interface {
	Name() string
	Check(ctx context.Context) (Status, string)
}

type Policy func(statuses []Status) Status

func DefaultPolicy(statuses []Status) Status {
	overall := StatusUP

	for _, status := range statuses {
		if status == StatusDOWN {
			overall = StatusDEGRADED
		}
	}

	return overall
}

type Registry struct {
	checkers []Checker
	policy   Policy
}

type Option func(*Registry)

func WithPolicy(policy Policy) Option {
	return func(r *Registry) {
		r.policy = policy
	}
}

func NewRegistry(checkers ...Checker) *Registry {
	return &Registry{checkers: checkers, policy: DefaultPolicy}
}

func (r *Registry) With(opts ...Option) *Registry {
	for _, opt := range opts {
		opt(r)
	}

	return r
}

type Report struct {
	Status     Status
	Components map[string]Component
}

func (r *Registry) Aggregate(ctx context.Context) Report {
	components := make(map[string]Component, len(r.checkers))
	statuses := make([]Status, 0, len(r.checkers))

	for _, c := range r.checkers {
		status, details := c.Check(ctx)
		components[c.Name()] = Component{Status: status, Details: details}
		statuses = append(statuses, status)
	}

	return Report{Status: r.policy(statuses), Components: components}
}
