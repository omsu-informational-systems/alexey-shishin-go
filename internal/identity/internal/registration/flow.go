package registration

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

const (
	EventTypeRegistrationRequest = "account.registration.request"
	EventTypeRegistrationResult  = "account.registration.result"

	defaultReadinessPollInterval = 100 * time.Millisecond
	defaultReadinessTimeout      = 10 * time.Second
	defaultPrimeTimeout          = 2 * time.Second
	defaultFetchRetryBackoff     = time.Second
	defaultAwaitLogInterval      = 10 * time.Second
	defaultResendInterval        = 30 * time.Second
)

type Status string

const (
	StatusRegistered Status = "REGISTERED"
	StatusRejected   Status = "REJECTED"
)

type Result struct {
	Status Status
	Reason string
}

type Reply struct {
	AccountID   string
	CausationID string
	Status      Status
	Reason      string

	ack func(ctx context.Context) error
}

func NewReply(accountID, causationID string, status Status, reason string, ack func(ctx context.Context) error) Reply {
	return Reply{AccountID: accountID, CausationID: causationID, Status: status, Reason: reason, ack: ack}
}

func (r Reply) Commit(ctx context.Context) error {
	if r.ack == nil {
		return nil
	}

	return r.ack(ctx)
}

type ResultSource interface {
	Fetch(ctx context.Context) (Reply, error)
	Commit(ctx context.Context, reply Reply) error
	Prime(ctx context.Context) (Reply, bool)
	Ready() bool
}

type RegistrationRequest struct {
	SecretKey    string
	AccountID    string
	AccountName  string
	GroupID      string
	StrategyID   string
	StrategyName string
	ServiceName  string
	Description  *string
}

type RequestPublisher interface {
	Publish(ctx context.Context, topic, key, correlationID string, request RegistrationRequest) (eventID string, err error)
}

type IDSource interface {
	NewID() string
}

type Flow struct {
	Producer RequestPublisher
	Consumer ResultSource
	Identity account.Identity

	RequestTopic string
	ResultTopic  string

	Health *HealthChecker
	Logger *slog.Logger
	Clock  clock.Clock
	IDs    IDSource

	ReadinessPollInterval time.Duration
	ReadinessTimeout      time.Duration
	AwaitLogInterval      time.Duration
	ResendInterval        time.Duration
	RetryBackoffMin       time.Duration
	RetryBackoffMax       time.Duration
}

func (f *Flow) idsOrDefault() IDSource {
	if f.IDs != nil {
		return f.IDs
	}

	return ids.SystemSource{}
}

func (f *Flow) clockOrDefault() clock.Clock {
	if f.Clock != nil {
		return f.Clock
	}

	return clock.System()
}

func (f *Flow) log() *slog.Logger {
	if f.Logger != nil {
		return f.Logger
	}

	return slog.Default()
}

type runState struct {
	correlationID string
	sent          map[string]struct{}
	primed        bool
	pending       *Reply
}

func (s *runState) isOwnRequest(eventID string) bool {
	_, ok := s.sent[eventID]

	return ok
}

func (f *Flow) ensureReady(ctx context.Context, st *runState) error {
	if !st.primed {
		primeCtx, cancel := f.clockOrDefault().WithTimeout(ctx, defaultPrimeTimeout)
		reply, ok := f.Consumer.Prime(primeCtx)

		cancel()

		st.primed = true
		if ok {
			st.pending = &reply
		}
	}

	timeout := f.ReadinessTimeout
	if timeout <= 0 {
		timeout = defaultReadinessTimeout
	}

	interval := f.ReadinessPollInterval
	if interval <= 0 {
		interval = defaultReadinessPollInterval
	}

	ck := f.clockOrDefault()
	deadline := ck.Now().Add(timeout)

	for {
		if f.Consumer.Ready() {
			return nil
		}

		if ck.Now().After(deadline) {
			return fmt.Errorf("registration: registration-result reader not ready after %s", timeout)
		}

		select {
		case <-ck.After(interval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (f *Flow) Run(ctx context.Context) (Result, error) {
	st := &runState{
		correlationID: f.idsOrDefault().NewID(),
		sent:          make(map[string]struct{}),
	}

	for attempt := 1; ; attempt++ {
		result, err := f.runOnce(ctx, st)
		if err == nil {
			return result, nil
		}

		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}

		delay := retry.Backoff(attempt, f.RetryBackoffMin, f.RetryBackoffMax)
		f.log().Warn("registration attempt failed, retrying",
			"attempt", attempt, "retryIn", delay.String(), "error", err.Error())

		if sleepErr := clock.Sleep(ctx, f.clockOrDefault(), delay); sleepErr != nil {
			return Result{}, sleepErr
		}
	}
}

func (f *Flow) runOnce(ctx context.Context, st *runState) (Result, error) {
	if err := f.ensureReady(ctx, st); err != nil {
		return Result{}, fmt.Errorf("registration: readiness wait failed: %w", err)
	}

	for {
		publishedAt, err := f.publishRequest(ctx, st)
		if err != nil {
			return Result{}, err
		}

		result, done, err := f.awaitResult(ctx, st, publishedAt)
		if err != nil {
			return Result{}, err
		}

		if done {
			return result, nil
		}
	}
}

func (f *Flow) publishRequest(ctx context.Context, st *runState) (time.Time, error) {
	description := (*string)(nil)

	if f.Identity.Description() != "" {
		d := f.Identity.Description()
		description = &d
	}

	request := RegistrationRequest{
		SecretKey:    f.Identity.SecretKey(),
		AccountID:    f.Identity.AccountID(),
		AccountName:  f.Identity.AccountName(),
		GroupID:      f.Identity.GroupID(),
		StrategyID:   f.Identity.StrategyID(),
		StrategyName: f.Identity.StrategyName(),
		ServiceName:  f.Identity.ServiceName(),
		Description:  description,
	}

	publishedEventID, err := f.Producer.Publish(ctx, f.RequestTopic, f.Identity.AccountID(), st.correlationID, request)
	if err != nil {
		return time.Time{}, fmt.Errorf("registration: publish request: %w", err)
	}

	st.sent[publishedEventID] = struct{}{}

	f.log().Info("registration request sent",
		"eventId", publishedEventID,
		"correlationId", st.correlationID,
		"accountId", f.Identity.AccountID(),
		"topic", f.RequestTopic,
	)

	return f.clockOrDefault().Now(), nil
}

type awaitIntervals struct {
	logEvery    time.Duration
	resendAfter time.Duration
}

func (f *Flow) resolveAwaitIntervals() awaitIntervals {
	logEvery := f.AwaitLogInterval
	if logEvery <= 0 {
		logEvery = defaultAwaitLogInterval
	}

	resendAfter := f.ResendInterval
	if resendAfter <= 0 {
		resendAfter = defaultResendInterval
	}

	return awaitIntervals{logEvery: logEvery, resendAfter: resendAfter}
}

func (f *Flow) awaitResult(ctx context.Context, st *runState, publishedAt time.Time) (Result, bool, error) {
	intervals := f.resolveAwaitIntervals()
	logEvery, resendAfter := intervals.logEvery, intervals.resendAfter
	ck := f.clockOrDefault()
	lastLog := publishedAt

	for {
		now := ck.Now()

		elapsed := now.Sub(publishedAt)

		progress := f.logAwaitProgress(st, now, lastLog, elapsed, logEvery, resendAfter)
		if progress.logged {
			lastLog = now

			if progress.due {
				return Result{}, false, nil
			}
		}

		reply, outcome, err := f.nextReply(ctx, ck, st, publishedAt, lastLog, logEvery, resendAfter)

		switch outcome {
		case replyOutcomeAbort:
			return Result{}, false, err
		case replyOutcomeRetry:
			continue
		case replyOutcomeReady:
		}

		if result, done := f.handleReply(ctx, st, reply); done {
			return result, true, nil
		}
	}
}

type awaitProgress struct {
	due    bool
	logged bool
}

func (f *Flow) logAwaitProgress(
	st *runState, now, lastLog time.Time, elapsed, logEvery, resendAfter time.Duration,
) awaitProgress {
	if elapsed < resendAfter && now.Sub(lastLog) < logEvery {
		return awaitProgress{}
	}

	f.log().Info("awaiting registration result",
		"correlationId", st.correlationID,
		"accountId", f.Identity.AccountID(),
		"requestsSent", len(st.sent),
		"elapsed", elapsed.Round(time.Millisecond).String(),
	)

	return awaitProgress{due: elapsed >= resendAfter, logged: true}
}

type replyOutcome int

const (
	replyOutcomeReady replyOutcome = iota
	replyOutcomeRetry
	replyOutcomeAbort
)

func (f *Flow) nextReply(
	ctx context.Context, ck clock.Clock, st *runState, publishedAt, lastLog time.Time, logEvery, resendAfter time.Duration,
) (Reply, replyOutcome, error) {
	if st.pending != nil {
		reply := *st.pending
		st.pending = nil

		return reply, replyOutcomeReady, nil
	}

	deadline := lastLog.Add(logEvery)
	if resendDeadline := publishedAt.Add(resendAfter); resendDeadline.Before(deadline) {
		deadline = resendDeadline
	}

	sliceCtx, cancel := ck.WithDeadline(ctx, deadline)
	fetched, fetchErr := f.Consumer.Fetch(sliceCtx)
	sliceDone := sliceCtx.Err() != nil

	cancel()

	if fetchErr == nil {
		return fetched, replyOutcomeReady, nil
	}

	if ctx.Err() != nil {
		return Reply{}, replyOutcomeAbort, ctx.Err()
	}

	if sliceDone {
		return Reply{}, replyOutcomeRetry, fetchErr
	}

	f.log().Warn("registration result fetch failed, retrying", "error", fetchErr.Error())

	if sleepErr := clock.Sleep(ctx, ck, defaultFetchRetryBackoff); sleepErr != nil {
		return Reply{}, replyOutcomeAbort, sleepErr
	}

	return Reply{}, replyOutcomeRetry, nil
}

func (f *Flow) handleReply(ctx context.Context, st *runState, reply Reply) (Result, bool) {
	matches := reply.AccountID == f.Identity.AccountID() &&
		reply.CausationID != "" &&
		st.isOwnRequest(reply.CausationID)

	if !matches {
		f.log().Debug("registration result ignored, not ours",
			"accountId", reply.AccountID, "causationId", reply.CausationID)

		return Result{}, false
	}

	switch reply.Status {
	case StatusRegistered:
		f.commit(ctx, reply)

		if f.Health != nil {
			f.Health.MarkRegistered()
		}

		f.log().Info("registration succeeded", "accountId", f.Identity.AccountID())

		return Result{Status: reply.Status}, true
	case StatusRejected:
		f.commit(ctx, reply)

		if f.Health != nil {
			f.Health.MarkRejected(reply.Reason)
		}

		f.log().Error("registration rejected", "reason", reply.Reason)

		return Result{Status: reply.Status, Reason: reply.Reason}, true
	default:
		f.log().Warn("registration result has unknown status, ignoring", "status", string(reply.Status))

		return Result{}, false
	}
}

func (f *Flow) commit(ctx context.Context, reply Reply) {
	if err := f.Consumer.Commit(ctx, reply); err != nil {
		f.log().Warn("registration result commit failed", "error", err.Error())
	}
}
