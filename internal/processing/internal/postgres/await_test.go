package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

var errSleepLimit = errors.New("test sleep limit reached")

type scriptedPing struct {
	failures int
	failWith error
	calls    int
	onCall   func()
}

func (p *scriptedPing) ping(context.Context) error {
	p.calls++
	if p.onCall != nil {
		p.onCall()
	}

	if p.calls <= p.failures {
		return p.failWith
	}

	return nil
}

type recordedSleeps struct {
	limit     int
	durations []time.Duration
	err       error
}

func (s *recordedSleeps) sleep(_ context.Context, d time.Duration) error {
	if len(s.durations) >= s.limit {
		return errSleepLimit
	}

	s.durations = append(s.durations, d)

	return s.err
}

func awaitWith(logs *bytes.Buffer, ping *scriptedPing, sleeps *recordedSleeps) postgres.ReadinessWaiterForTest {
	return postgres.NewReadinessWaiterForTest(ping.ping, sleeps.sleep, slog.New(slog.NewTextHandler(logs, nil)), "postgres://vwap_user@db:5432/vwap")
}

func TestAwaitRetriesTransientFailuresUntilDatabaseIsReady(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"database system is starting up": &pgconn.PgError{Code: "57P03", Message: "the database system is starting up"},
		"connection exception":           &pgconn.PgError{Code: "08006"},
		"too many connections":           &pgconn.PgError{Code: "53300"},
		"connection refused":             &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		"dns failure":                    &net.DNSError{Err: "no such host", Name: "db", IsNotFound: true},
		"wrapped deadline":               fmt.Errorf("ping: %w", context.DeadlineExceeded),
		"eof":                            io.EOF,
		"unexpected eof":                 io.ErrUnexpectedEOF,
	}

	const failures = 3

	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			ping := &scriptedPing{failures: failures, failWith: cause}
			sleeps := &recordedSleeps{limit: 10}

			err := awaitWith(&logs, ping, sleeps).Await(context.Background())
			if err != nil {
				t.Fatalf("expected the wait to succeed once the database answers, got %v", err)
			}

			if ping.calls != failures+1 {
				t.Fatalf("expected %d ping calls, got %d", failures+1, ping.calls)
			}

			if got := strings.Count(logs.String(), "postgres unavailable, retrying"); got != failures {
				t.Fatalf("expected %d retry warnings, got %d in %q", failures, got, logs.String())
			}

			for attempt, got := range sleeps.durations {
				if want := retry.Backoff(attempt+1, postgres.AwaitBackoffFloor, postgres.AwaitBackoffCeiling); got != want {
					t.Fatalf("attempt %d: expected backoff %v, got %v", attempt+1, want, got)
				}
			}

			if len(sleeps.durations) != failures {
				t.Fatalf("expected %d backoff sleeps, got %d", failures, len(sleeps.durations))
			}
		})
	}
}

func TestAwaitReturnsPermanentFailureImmediatelyWithoutRetry(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"wrong password":        &pgconn.PgError{Code: "28P01", Message: `password authentication failed for user "vwap_user"`},
		"invalid authorization": &pgconn.PgError{Code: "28000"},
		"missing database":      &pgconn.PgError{Code: "3D000", Message: `database "vwap" does not exist`},
		"plain error":           errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			ping := &scriptedPing{failures: 1000, failWith: cause}
			sleeps := &recordedSleeps{limit: 3}

			err := awaitWith(&logs, ping, sleeps).Await(context.Background())

			if !errors.Is(err, cause) {
				t.Fatalf("expected the permanent cause to be returned, got %v", err)
			}

			if ping.calls != 1 {
				t.Fatalf("expected a single ping call, got %d", ping.calls)
			}

			if len(sleeps.durations) != 0 {
				t.Fatalf("expected no backoff sleep, got %v", sleeps.durations)
			}

			if strings.Contains(logs.String(), "retrying") {
				t.Fatalf("did not expect a retry warning, got %q", logs.String())
			}
		})
	}
}

func TestAwaitReportsContextErrorWhenCancelledDuringPing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	var logs bytes.Buffer

	ping := &scriptedPing{failures: 1000, failWith: context.Canceled, onCall: cancel}
	sleeps := &recordedSleeps{limit: 3}

	err := awaitWith(&logs, ping, sleeps).Await(ctx)

	if !errors.Is(err, ctx.Err()) {
		t.Fatalf("expected the bare context error, got %v", err)
	}

	if ping.calls != 1 || len(sleeps.durations) != 0 {
		t.Fatalf("expected one ping and no sleep, got %d pings and %d sleeps", ping.calls, len(sleeps.durations))
	}
}

func TestAwaitStopsWhenContextIsCancelledDuringBackoff(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	ping := &scriptedPing{failures: 1000, failWith: io.EOF}
	sleeps := &recordedSleeps{limit: 3, err: context.Canceled}

	err := awaitWith(&logs, ping, sleeps).Await(context.Background())

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the cancelled wait to return the context error, got %v", err)
	}

	if ping.calls != 1 {
		t.Fatalf("expected the wait to stop after the interrupted sleep, got %d pings", ping.calls)
	}
}
