package market

type SessionPhase string

const (
	SessionPhaseOutsideMainSession = SessionPhase("OUTSIDE_MAIN_SESSION")
	SessionPhaseMainSessionWarmup  = SessionPhase("MAIN_SESSION_WARMUP")
	SessionPhaseMainSession        = SessionPhase("MAIN_SESSION")
	SessionPhaseFlatten            = SessionPhase("FLATTEN")
)

func (s SessionPhase) AllowsEntries() bool {
	return s == SessionPhaseMainSession || s == SessionPhaseMainSessionWarmup
}
