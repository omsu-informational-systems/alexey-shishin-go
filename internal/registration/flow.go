package registration

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/retry"
)

const (
	eventTypeRegistrationRequest = "account.registration.request"
	eventTypeRegistrationResult  = "account.registration.result"

	defaultReadinessPollInterval = 100 * time.Millisecond
	defaultReadinessTimeout      = 10 * time.Second
	defaultPrimeTimeout          = 2 * time.Second
	defaultFetchRetryBackoff     = time.Second
	defaultAwaitLogInterval      = 10 * time.Second
	defaultResendInterval        = 30 * time.Second
)

type Result struct {
	Status events.RegistrationStatus
	Reason string
}

type resultReader interface {
	Fetch(ctx context.Context) (broker.Message, error)
	Commit(ctx context.Context, msg broker.Message) error
	Prime(ctx context.Context) (broker.Message, bool)
	Ready() bool
}

type publisher interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type Flow struct {
	Producer publisher
	Consumer resultReader
	Identity account.Identity

	RequestTopic string
	ResultTopic  string

	Health *HealthChecker
	Logger *slog.Logger

	ReadinessPollInterval time.Duration
	ReadinessTimeout      time.Duration
	AwaitLogInterval      time.Duration
	ResendInterval        time.Duration
	RetryBackoffMin       time.Duration
	RetryBackoffMax       time.Duration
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
	pending       *broker.Message
}

func (s *runState) isOwnRequest(eventID string) bool {
	_, ok := s.sent[eventID]
	return ok
}

func (f *Flow) ensureReady(ctx context.Context, st *runState) error {
	if !st.primed {
		primeCtx, cancel := context.WithTimeout(ctx, defaultPrimeTimeout)
		msg, ok := f.Consumer.Prime(primeCtx)
		cancel()
		st.primed = true
		if ok {
			st.pending = &msg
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

	deadline := time.Now().Add(timeout)
	for {
		if f.Consumer.Ready() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("registration: registration-result reader not ready after %s", timeout)
		}
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (f *Flow) Run(ctx context.Context) (Result, error) {
	st := &runState{
		correlationID: events.NewUUIDv4(),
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
		if sleepErr := retry.SleepOrDone(ctx, delay); sleepErr != nil {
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
	if f.Identity.Description != "" {
		d := f.Identity.Description
		description = &d
	}

	requestPayload := events.RegistrationRequestPayload{
		SecretKey:    f.Identity.SecretKey,
		AccountID:    f.Identity.AccountID,
		AccountName:  f.Identity.AccountName,
		GroupID:      f.Identity.GroupID,
		StrategyID:   f.Identity.StrategyID,
		StrategyName: f.Identity.StrategyName,
		ServiceName:  f.Identity.ServiceName,
		Description:  description,
	}

	requestEnvelope := events.NewEnvelope(eventTypeRegistrationRequest, st.correlationID, f.Identity.ServiceName, nil, requestPayload)
	st.sent[requestEnvelope.EventID] = struct{}{}

	if err := f.Producer.Produce(ctx, f.RequestTopic, f.Identity.AccountID, requestEnvelope); err != nil {
		return time.Time{}, fmt.Errorf("registration: publish request: %w", err)
	}

	f.log().Info("registration request sent",
		"eventId", requestEnvelope.EventID,
		"correlationId", requestEnvelope.CorrelationID,
		"accountId", f.Identity.AccountID,
		"topic", f.RequestTopic,
	)
	return time.Now(), nil
}

func (f *Flow) awaitResult(ctx context.Context, st *runState, publishedAt time.Time) (Result, bool, error) {
	logEvery := f.AwaitLogInterval
	if logEvery <= 0 {
		logEvery = defaultAwaitLogInterval
	}
	resendAfter := f.ResendInterval
	if resendAfter <= 0 {
		resendAfter = defaultResendInterval
	}

	lastLog := publishedAt

	for {
		now := time.Now()
		elapsed := now.Sub(publishedAt)
		if elapsed >= resendAfter || now.Sub(lastLog) >= logEvery {
			lastLog = now
			f.log().Info("awaiting registration result",
				"correlationId", st.correlationID,
				"accountId", f.Identity.AccountID,
				"requestsSent", len(st.sent),
				"elapsed", elapsed.Round(time.Millisecond).String(),
			)
			if elapsed >= resendAfter {
				return Result{}, false, nil
			}
		}

		var msg broker.Message
		if st.pending != nil {
			msg = *st.pending
			st.pending = nil
		} else {
			deadline := lastLog.Add(logEvery)
			if resendDeadline := publishedAt.Add(resendAfter); resendDeadline.Before(deadline) {
				deadline = resendDeadline
			}
			sliceCtx, cancel := context.WithDeadline(ctx, deadline)
			fetched, fetchErr := f.Consumer.Fetch(sliceCtx)
			sliceDone := sliceCtx.Err() != nil
			cancel()

			if fetchErr != nil {
				if ctx.Err() != nil {
					return Result{}, false, ctx.Err()
				}
				if sliceDone {
					continue
				}
				f.log().Warn("registration result fetch failed, retrying", "error", fetchErr.Error())
				if sleepErr := retry.SleepOrDone(ctx, defaultFetchRetryBackoff); sleepErr != nil {
					return Result{}, false, sleepErr
				}
				continue
			}
			msg = fetched
		}

		if result, done := f.handleMessage(ctx, st, msg); done {
			return result, true, nil
		}
	}
}

func (f *Flow) handleMessage(ctx context.Context, st *runState, msg broker.Message) (Result, bool) {
	var resultEnvelope events.Envelope
	if decodeErr := json.Unmarshal(msg.Value, &resultEnvelope); decodeErr != nil {
		f.log().Warn("registration result envelope decode failed, skipping", "error", decodeErr.Error())
		return Result{}, false
	}

	if resultEnvelope.EventType != eventTypeRegistrationResult {
		return Result{}, false
	}

	var resultPayload events.RegistrationResultPayload
	if decodeErr := resultEnvelope.DecodePayload(&resultPayload); decodeErr != nil {
		f.log().Warn("registration result payload decode failed, skipping", "error", decodeErr.Error())
		return Result{}, false
	}

	matches := resultPayload.AccountID == f.Identity.AccountID &&
		resultEnvelope.CausationID != nil &&
		st.isOwnRequest(*resultEnvelope.CausationID)

	if !matches {
		f.log().Debug("registration result ignored, not ours",
			"eventId", resultEnvelope.EventID, "correlationId", resultEnvelope.CorrelationID)
		return Result{}, false
	}

	switch resultPayload.Status {
	case events.RegistrationStatusRegistered:
		f.commit(ctx, msg)
		if f.Health != nil {
			f.Health.MarkRegistered()
		}
		f.log().Info("registration succeeded", "accountId", f.Identity.AccountID)
		return Result{Status: resultPayload.Status}, true
	case events.RegistrationStatusRejected:
		f.commit(ctx, msg)
		if f.Health != nil {
			f.Health.MarkRejected(resultPayload.Reason)
		}
		f.log().Error("registration rejected", "reason", resultPayload.Reason)
		return Result{Status: resultPayload.Status, Reason: resultPayload.Reason}, true
	default:
		f.log().Warn("registration result has unknown status, ignoring", "status", string(resultPayload.Status))
		return Result{}, false
	}
}

func (f *Flow) commit(ctx context.Context, msg broker.Message) {
	if err := f.Consumer.Commit(ctx, msg); err != nil {
		f.log().Warn("registration result commit failed", "error", err.Error())
	}
}
